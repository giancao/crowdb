// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use arc_swap::ArcSwap;
use crowdb_paxos_kv::cluster::px_kv_store::PxKvStore;
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv::kv::CrowdbTreeStoreKind;
use crowdb_paxos_kv::metrics::MetricsRegistry;
use crowdb_paxos_kv::wal::IoBackend;

use crate::recovery::damaged::DamagedGroup;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

/// Parse the `node.wal_backend` value (the configuration's validation already
/// restricts it to `["file", "uring", "mem-block", "block-device"]`) into the
/// WAL's [`IoBackend`].
fn parse_wal_backend(config: &PaxosKvConfig) -> std::io::Result<IoBackend> {
    match config.wal_backend.as_str() {
        "local-volume" => Ok(IoBackend::LocalHost(Arc::new(
            crowdb_paxos_kv::wal::local_host::LocalHost::open(
                &config.node.local_intervals,
                &config.wal_root,
            )?,
        ))),
        "uring" => IoBackend::uring(),
        "mem-block" => Ok(IoBackend::mem_block()),
        "block-device" => Ok(IoBackend::block_device()),
        _ => Ok(IoBackend::File),
    }
}

pub struct PaxosKvStoreRegistry {
    stores: ArcSwap<HashMap<u64, Arc<PxKvStore>>>,
    /// Groups found with a damaged journal at startup. They do not run.
    damaged: ArcSwap<Vec<DamagedGroup>>,
    pub(crate) bootstrap_executing: std::sync::atomic::AtomicBool,
    pub(crate) bootstrap_idle: tokio::sync::Notify,
    /// Unified cluster configuration (all sub-configs + flags + paths).
    pub config: PaxosKvConfig,
    /// Parsed WAL I/O backend (derived from `config.wal_backend`).
    pub wal_backend: Arc<IoBackend>,
    /// Parsed crowdb-tree page store (derived from `config.crowtree_store_kind`).
    pub crowtree_store_kind: CrowdbTreeStoreKind,
    /// Shared by normal startup, restore, management creation and recreation.
    pub tree_runtime: Arc<crowdb_tree_ffi::TreeRuntime>,
    /// Port pool for KV server listeners, populated from `node.rpc_ports`.
    /// Used by `add_store` as a fallback before `persisted_port_for_store`.
    port_pool: Mutex<Vec<u16>>,
    /// Metrics registry shared by all stores. `None` when metrics disabled.
    pub metrics_registry: Option<Arc<Mutex<MetricsRegistry>>>,
    /// crowdb-rpc I/O worker count from the merged server config. Applied to
    /// each `PxKvStore` at construction.
    pub rpc_workers: u32,
}

impl Default for PaxosKvStoreRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl PaxosKvStoreRegistry {
    /// After stopping management ingress, waits for the accepted directory
    /// mutation to finish, including work that outlived its HTTP waiter.
    pub async fn wait_management_idle(&self) {
        loop {
            let idle = self.bootstrap_idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if !self
                .bootstrap_executing
                .load(std::sync::atomic::Ordering::Acquire)
            {
                return;
            }
            idle.await;
        }
    }

    #[must_use]
    pub(crate) fn new() -> Self {
        Self::with_config(PaxosKvConfig::default())
    }

    /// Construct a registry from an already validated configuration.
    ///
    /// # Panics
    /// Panics when the configured backend cannot initialize. Startup code
    /// should use [`Self::try_with_config`] to return an actionable error.
    #[must_use]
    pub fn with_config(config: PaxosKvConfig) -> Self {
        Self::try_with_config(config).expect("server storage backends must initialize")
    }

    /// Construct a registry with the selected Tree page store and WAL backend.
    ///
    /// # Errors
    /// Returns an error for unsupported Tree settings or a backend initialization failure.
    pub fn try_with_config(config: PaxosKvConfig) -> std::io::Result<Self> {
        config
            .validate_tree_config()
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        let crowtree_store_kind = match config.crowtree_store_kind.as_str() {
            "block" => CrowdbTreeStoreKind::Disk,
            "mem-block" => CrowdbTreeStoreKind::Mem,
            backend => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("unsupported Paxos-KV Tree backend '{backend}'; expected block or mem-block"),
                ));
            }
        };
        let tree_runtime = Arc::new(
            crowdb_tree_ffi::TreeRuntime::new(config.tree_runtime.runtime_options())
                .map_err(|error| std::io::Error::other(format!("requested Tree runtime: {error}")))?,
        );
        let wal_backend = Arc::new(parse_wal_backend(&config).map_err(|error| {
            std::io::Error::new(
                error.kind(),
                format!("requested WAL backend '{}': {error}", config.wal_backend),
            )
        })?);
        let rpc_workers = config.server.rpc_workers;
        Ok(Self {
            stores: ArcSwap::from_pointee(HashMap::new()),
            damaged: ArcSwap::from_pointee(Vec::new()),
            bootstrap_executing: std::sync::atomic::AtomicBool::new(false),
            bootstrap_idle: tokio::sync::Notify::new(),
            wal_backend,
            crowtree_store_kind,
            tree_runtime,
            config,
            port_pool: Mutex::new(Vec::new()),
            metrics_registry: None,
            rpc_workers,
        })
    }

    /// Builder-style setter for the metrics registry.
    #[must_use]
    pub fn with_metrics_registry(mut self, registry: Arc<Mutex<MetricsRegistry>>) -> Self {
        self.metrics_registry = Some(registry);
        self
    }

    /// Builder-style setter for the crowdb-rpc worker count.
    #[must_use]
    pub fn with_rpc_workers(mut self, workers: u32) -> Self {
        self.rpc_workers = workers;
        self
    }

    /// Set the port pool (from `node.rpc_ports`).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    pub fn set_port_pool(&self, ports: Vec<u16>) {
        *self.port_pool.lock().unwrap() = ports;
    }

    /// Try to allocate the next port from the pool. Returns `None` if the
    /// pool is empty or exhausted.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    #[must_use]
    pub fn next_port(&self) -> Option<u16> {
        let mut pool = self.port_pool.lock().unwrap();
        if pool.is_empty() {
            None
        } else {
            Some(pool.remove(0))
        }
    }

    /// Remove a restored store's persisted port from the allocation pool.
    ///
    /// # Panics
    /// Panics if the internal mutex is poisoned.
    pub fn claim_port(&self, port: u16) {
        let mut pool = self.port_pool.lock().unwrap();
        pool.retain(|candidate| *candidate != port);
    }

    /// Peek at the first port in the pool without removing it. Used to
    /// derive the RPC endpoint for store 0 in first-boot mode (before the
    /// store is created via `/system/init`).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    #[must_use]
    pub fn first_port(&self) -> Option<u16> {
        self.port_pool.lock().unwrap().first().copied()
    }

    pub fn add_store(&self, store_id: u64, store: &Arc<PxKvStore>) {
        loop {
            let current = self.stores.load_full();
            let mut replacement = (*current).clone();
            replacement.insert(store_id, Arc::clone(store));
            let previous = self.stores.compare_and_swap(&current, Arc::new(replacement));
            if Arc::ptr_eq(&previous, &current) {
                return;
            }
        }
    }

    #[must_use]
    pub fn get_store(&self, store_id: u64) -> Option<Arc<PxKvStore>> {
        self.stores.load().get(&store_id).cloned()
    }

    /// All hosted store IDs.
    #[must_use]
    pub(crate) fn store_ids(&self) -> Vec<u64> {
        self.stores.load().keys().copied().collect()
    }

    #[must_use]
    pub(crate) fn remove_store(&self, store_id: u64) -> Option<Arc<PxKvStore>> {
        loop {
            let current = self.stores.load_full();
            let store = current.get(&store_id)?.clone();
            let mut replacement = (*current).clone();
            replacement.remove(&store_id);
            let previous = self.stores.compare_and_swap(&current, Arc::new(replacement));
            if Arc::ptr_eq(&previous, &current) {
                return Some(store);
            }
        }
    }

    /// List a group as damaged, replacing an earlier entry of the same group.
    pub fn add_damaged(&self, group: &DamagedGroup) {
        self.damaged.rcu(|current| {
            let mut replacement: Vec<DamagedGroup> = current
                .iter()
                .filter(|other| (other.store_id, other.group_id) != (group.store_id, group.group_id))
                .cloned()
                .collect();
            replacement.push(group.clone());
            replacement.sort_by_key(|group| (group.store_id, group.group_id));
            replacement
        });
    }

    /// The damaged entry of a group, if it has one.
    #[must_use]
    pub fn damaged_group(&self, store_id: u64, group_id: u64) -> Option<DamagedGroup> {
        self.damaged
            .load()
            .iter()
            .find(|group| (group.store_id, group.group_id) == (store_id, group_id))
            .cloned()
    }

    /// The damaged groups of a store, by group id.
    #[must_use]
    pub fn damaged_in_store(&self, store_id: u64) -> Vec<DamagedGroup> {
        self.damaged
            .load()
            .iter()
            .filter(|group| group.store_id == store_id)
            .cloned()
            .collect()
    }

    /// Drop the damaged entry of a group: its journal was set aside.
    pub(crate) fn clear_damaged(&self, store_id: u64, group_id: u64) {
        self.damaged.rcu(|current| {
            current
                .iter()
                .filter(|group| (group.store_id, group.group_id) != (store_id, group_id))
                .cloned()
                .collect::<Vec<_>>()
        });
    }

    #[must_use]
    pub fn stores_snapshot(&self) -> Arc<HashMap<u64, Arc<PxKvStore>>> {
        self.stores.load_full()
    }

    #[must_use]
    pub(crate) fn contains_store(&self, store_id: u64) -> bool {
        self.stores.load().contains_key(&store_id)
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.stores.load().is_empty()
    }

    #[must_use]
    pub fn store_count(&self) -> usize {
        self.stores.load().len()
    }
}
