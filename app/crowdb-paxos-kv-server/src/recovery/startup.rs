// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tracing::info;

use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv::cluster::group_config::{PxGroupConfig, PxGroupMember};
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::local_replica::{PxLocalReplica, PxLocalReplicaRole};
use crowdb_paxos_kv::cluster::node_config::NodeConfigStore;
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv::kv::{CrowdbTreeConfig, CrowdbTreeEngine, CrowdbTreeStoreKind, KVEngine};
use crowdb_paxos_kv::wal::{IoBackend, WalEngine};
use crowdb_protocol::kv_membership::FIRST_MEMBERSHIP_EPOCH;

/// Load persisted group config and apply it to the group.
///
/// Reads from `node-config.json` (the per-node config cache). If the
/// group entry is present, the group is seeded with the durable
/// membership so it does not start as a `quorum=1` singleton in the
/// restore window. The node config store is also set on the group so
/// future `persist_config` calls write to the same file.
async fn maybe_apply_persisted_config(
    group: &mut PxGroup,
    config_root: &Path,
    store_id: u64,
) -> io::Result<()> {
    let node_store = NodeConfigStore::new(config_root);
    if let Some(config) = node_store.load_group(store_id, group.group_id()).await? {
        if config.group_id == group.group_id() {
            group.apply_config(&config);
        }
    }
    group.set_node_config_store(node_store, store_id, group.group_id());
    Ok(())
}

async fn persist_creation_identity(
    config_root: &Path,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    voting: bool,
) -> io::Result<bool> {
    let store = NodeConfigStore::new(config_root);
    if let Some(existing) = store.load().await?.group(store_id, group_id) {
        if existing.replica_id != replica_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "requested replica identity conflicts with persisted group",
            ));
        }
        return Ok(false);
    }
    let seed = PxGroupConfig {
        group_id,
        members: vec![PxGroupMember {
            replica_id,
            endpoint: String::new(),
            voting,
        }],
        // A voting replica is created in its group's first configuration and
        // holds the epoch Group 0 records for it. A joining replica is in no
        // configuration yet: it takes the epoch of the member it joins from.
        membership_epoch: if voting { FIRST_MEMBERSHIP_EPOCH } else { 0 },
        ..PxGroupConfig::default()
    };
    // A WAL directory makes the group discoverable after a crash. Persist its
    // local identity first, so restore cannot substitute the CLI default.
    store.save_group(store_id, &seed, replica_id).await?;
    Ok(true)
}

#[must_use]
pub fn store_wal_root(wal_root: &Path, store_id: u64) -> PathBuf {
    wal_root.join(format!("store{store_id}"))
}

/// Delete what a group holds on disk: its Tree directory, then its journal
/// directory. The journal directory goes last: it is what a restore finds
/// a removal that did not complete by. The group's entry in
/// `node-config.json` is removed before this is called; that is the point
/// from which the group is gone. A directory that does not exist is no
/// error.
///
/// # Errors
/// Returns the IO error of the directory that could not be deleted.
pub async fn remove_group_dirs(
    wal_backend: &IoBackend,
    config: &PaxosKvConfig,
    store_id: u64,
    group_id: u64,
) -> io::Result<()> {
    if let IoBackend::LocalHost(host) = wal_backend {
        return host.remove_group(store_id, group_id);
    }
    let absent = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
    let tree = store_crowdb_tree_path(&config.data_root, store_id, group_id);
    if let Err(error) = tokio::fs::remove_dir_all(&tree).await {
        if !absent(&error) {
            return Err(io::Error::new(
                error.kind(),
                format!("failed to delete engine dir {}: {error}", tree.display()),
            ));
        }
    }
    let journal = store_wal_root(&config.wal_root, store_id).join(format!("group{group_id}"));
    if let Err(error) = wal_backend.remove_dir_all(&journal).await {
        if !absent(&error) {
            return Err(io::Error::new(
                error.kind(),
                format!("failed to delete WAL dir {}: {error}", journal.display()),
            ));
        }
    }
    Ok(())
}

/// Durable per-group crowdb-tree directory path: `{data_root}/store{store_id}/group{group_id}`.
/// `PageDiskStore` creates `{store_id}-{group_id}.blk-*` files directly in this directory.
#[must_use]
pub fn store_crowdb_tree_path(data_root: &Path, store_id: u64, group_id: u64) -> PathBuf {
    data_root
        .join(format!("store{store_id}"))
        .join(format!("group{group_id}"))
}

/// Identifies the failed restore stage without classifying unrelated WAL I/O.
#[derive(Debug)]
pub(crate) struct TreeOpenError(io::Error);

impl TreeOpenError {
    // The host validates the WAL manifest as well as opening the native Tree.
    // A failed manifest must never authorize discarding the Tree on replacement.
    fn from_local_host(error: io::Error) -> io::Error {
        if matches!(
            error
                .get_ref()
                .and_then(|e| e.downcast_ref::<crowdb_tree_ffi::CtError>()),
            Some(crowdb_tree_ffi::CtError::Corruption)
        ) {
            io::Error::new(io::ErrorKind::InvalidData, TreeOpenError(error))
        } else {
            error
        }
    }
}

impl std::fmt::Display for TreeOpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Tree open failed: {}", self.0)
    }
}

impl std::error::Error for TreeOpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

pub(crate) fn local_tree_options(
    config: &PaxosKvConfig,
    path: &Path,
    store_id: u64,
    group_id: u64,
    page_store_kind: CrowdbTreeStoreKind,
    runtime: Arc<crowdb_tree_ffi::TreeRuntime>,
) -> CrowdbTreeConfig {
    let mut opt = CrowdbTreeConfig {
        path: Some(path.to_string_lossy().into_owned()),
        page_store_kind,
        store_id: u32::try_from(store_id).unwrap_or(0),
        group_id: u32::try_from(group_id).unwrap_or(0),
        log_dir: config.log_dir.clone(),
        runtime: Some(runtime),
        runtime_binding: config.tree_runtime.binding_options(),
        log_file_prefix: "crowdb-paxos-kv-server-tree".to_string(),
        ..Default::default()
    };
    config.tree.apply_to(&mut opt);
    opt
}

/// Open (creating on first boot) the durable crowdb-tree engine backing
/// `(store_id, group_id)`'s learner, boxed for [`PxLearner::with_engine`]
/// via [`PxLocalReplica::restore_from_replay_with_engine`].
///
/// # Errors
///
/// Returns an I/O error if the parent directory cannot be created, or if
/// the async Tree open fails.
pub(super) async fn open_crowdb_tree_engine(
    data_root: &Path,
    store_id: u64,
    group_id: u64,
    page_store_kind: CrowdbTreeStoreKind,
    config: &PaxosKvConfig,
    runtime: Arc<crowdb_tree_ffi::TreeRuntime>,
    medium: Option<Arc<crowdb_tree_ffi::PageStore>>,
) -> io::Result<Box<dyn KVEngine>> {
    let path = store_crowdb_tree_path(data_root, store_id, group_id);
    if medium.is_none() {
        tokio::fs::create_dir_all(&path).await?;
    }
    let mut opt = local_tree_options(config, &path, store_id, group_id, page_store_kind, runtime);
    let injected = medium.is_some();
    opt.page_store = medium;
    info!(
        store_id,
        group_id,
        page_store_kind = ?page_store_kind,
        path = %path.display(),
        "opening crowdb-tree engine"
    );
    let opened = if page_store_kind == CrowdbTreeStoreKind::Disk && !injected {
        let mut directory = tokio::fs::read_dir(&path).await?;
        let mut names = Vec::new();
        while let Some(entry) = directory.next_entry().await? {
            names.push(entry.file_name());
        }
        CrowdbTreeEngine::open_block_from_names(&opt, &names).await
    } else {
        CrowdbTreeEngine::open_async(&opt).await
    };
    let engine = opened.map_err(|e| {
        let kind = if e == crowdb_tree_ffi::CtError::Corruption {
            io::ErrorKind::InvalidData
        } else {
            io::ErrorKind::Other
        };
        io::Error::new(
            kind,
            format!("CrowdbTreeEngine::open({}) failed: {e:?}", path.display()),
        )
    })?;
    Ok(Box::new(engine))
}

/// Create a live group by replaying any existing WAL, restoring the local
/// replica state, attaching a fresh `WalEngine`, and seeding the next proposal
/// slot / segment id using a standalone host. Production groups share the
/// registry host through `create_group_with_wal_on_runtime`.
///
/// # Errors
///
/// Returns any I/O or replay/restore error encountered while scanning the
/// existing WAL, creating the new WAL engine, opening the durable crowdb-tree
/// engine, or rebuilding the local replica.
#[allow(clippy::too_many_arguments)]
pub async fn create_group_with_wal(
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    initial_role: PxLocalReplicaRole,
    config: &PaxosKvConfig,
    wal_backend: Arc<IoBackend>,
    crowtree_store_kind: CrowdbTreeStoreKind,
) -> io::Result<PxGroup> {
    config
        .validate_tree_config()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let runtime = Arc::new(
        crowdb_tree_ffi::TreeRuntime::new(config.tree_runtime.runtime_options())
            .map_err(|error| io::Error::other(format!("standalone Tree runtime: {error}")))?,
    );
    create_group_with_wal_on_runtime(
        store_id,
        group_id,
        replica_id,
        initial_role,
        config,
        wal_backend,
        crowtree_store_kind,
        runtime,
    )
    .await
}

/// Create or restore a group with its host-owned shared runtime.
/// # Errors
/// Returns an error for invalid limits, page store recovery failures or failed
/// accepted-log application.
#[allow(clippy::too_many_arguments)]
pub async fn create_group_with_wal_on_runtime(
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    initial_role: PxLocalReplicaRole,
    config: &PaxosKvConfig,
    wal_backend: Arc<IoBackend>,
    crowtree_store_kind: CrowdbTreeStoreKind,
    runtime: Arc<crowdb_tree_ffi::TreeRuntime>,
) -> io::Result<PxGroup> {
    create_group(
        store_id,
        group_id,
        replica_id,
        initial_role,
        config,
        wal_backend,
        crowtree_store_kind,
        runtime,
        true,
        None,
    )
    .await
}

/// Create the group of a replica that joins an existing group. The replica
/// does not vote until an install promotes it, and the identity written
/// before its journal exists says so: a restart in the middle of the join
/// does not bring it back as a voter.
/// # Errors
/// As [`create_group_with_wal_on_runtime`].
pub async fn create_joining_group_on_runtime(
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    config: &PaxosKvConfig,
    wal_backend: Arc<IoBackend>,
    crowtree_store_kind: CrowdbTreeStoreKind,
    runtime: Arc<crowdb_tree_ffi::TreeRuntime>,
) -> io::Result<PxGroup> {
    create_group(
        store_id,
        group_id,
        replica_id,
        PxLocalReplicaRole::Follower,
        config,
        wal_backend,
        crowtree_store_kind,
        runtime,
        false,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_group(
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    initial_role: PxLocalReplicaRole,
    config: &PaxosKvConfig,
    wal_backend: Arc<IoBackend>,
    crowtree_store_kind: CrowdbTreeStoreKind,
    runtime: Arc<crowdb_tree_ffi::TreeRuntime>,
    local_voting: bool,
    medium: Option<Arc<crowdb_tree_ffi::PageStore>>,
) -> io::Result<PxGroup> {
    if !matches!(
        crowtree_store_kind,
        CrowdbTreeStoreKind::Disk | CrowdbTreeStoreKind::Mem
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Paxos-KV Tree backend must be block or mem-block",
        ));
    }
    config
        .validate_tree_config()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    crate::mgmt::group_creation::check_restore(&config.config_root, store_id, group_id, replica_id).await?;
    let fresh =
        persist_creation_identity(&config.config_root, store_id, group_id, replica_id, local_voting).await?;
    let mut wal_config = config.wal.clone();
    let (wal_backend, medium) = if let IoBackend::LocalHost(host) = wal_backend.as_ref() {
        let (set, tree) = host
            .group(store_id, group_id, replica_id, wal_config.wal_segment_size, fresh)
            .map_err(TreeOpenError::from_local_host)?;
        wal_config.wal_disks = set.pipeline_paths().to_vec();
        (Arc::new(IoBackend::LocalVolumes(set)), Some(tree))
    } else {
        wal_config.set_root(store_wal_root(&config.wal_root, store_id));
        (wal_backend, medium)
    };
    // Preserve the typed WAL tunables from the effective server config while
    // deriving the per-store root. Rebuilding a fresh `WalConfig` here would
    // silently discard segment, flush, retention, and alignment settings.
    wal_config.wal_skip_fsync = config.wal_skip_fsync;
    // The Tree holds the current data and the WAL the journal behind it.
    // Open the Tree first: the slot its durable root covers is where the
    // journal's part in recovery begins. A group whose Tree does not open
    // gets no WAL directory and is not found by a later restore scan.
    let engine = open_crowdb_tree_engine(
        &config.data_root,
        store_id,
        group_id,
        crowtree_store_kind,
        config,
        runtime,
        medium,
    )
    .await
    .map_err(|e| io::Error::new(e.kind(), TreeOpenError(e)))?;
    let tree_coverage = engine.resume_from_slot();
    // The journal behind the Tree's coverage is history: its sealed
    // segments are not read, other members ask for it by slot range.
    // Journal damage is reported only when every reading agrees on it.
    let mut replay = super::segment_tail::replay_before_serving(
        config,
        &wal_backend,
        &wal_config,
        store_id,
        group_id,
        replica_id,
        tree_coverage,
    )
    .await?;
    let wal = WalEngine::create_from_replay(
        wal_backend,
        wal_config,
        group_id,
        replay.max_segment_id,
        std::mem::take(&mut replay.index),
        &replay.pending_entries,
    )
    .await?;
    wal.set_snapshot_slot(tree_coverage);
    let mut local_replica =
        PxLocalReplica::restore_from_replay_with_engine(replica_id, initial_role, &replay, engine).await?;
    local_replica.set_wal(wal);

    let mut group = PxGroup::new(group_id, local_replica);
    maybe_apply_persisted_config(&mut group, &config.config_root, store_id).await?;
    // A join starts the replica non-voting whatever entry it found.
    if !local_voting {
        group.set_local_voting(false);
    }
    // If the caller initialized the group as Leader, the proposal leadership
    // gate (current_term == proposing_term) will not open until the term is
    // stamped. The election driver handles this on a real win, but groups
    // created/restored as Leader (e.g., single-replica management API) may
    // serve proposals before the driver runs, so stamp it synchronously here.
    if initial_role == PxLocalReplicaRole::Leader {
        let term = group.local_replica().current_term_snapshot();
        group.stamp_proposing_term(term);
    }
    group.set_from_config(config);
    info!(
        store_id,
        group_id,
        max_inflight = config.max_inflight(),
        reject_on_window_full = config.reject_on_inflight_window_full(),
        coalesce_max_keys = config.paxos.coalesce_max_keys,
        skip_fsync = config.wal_skip_fsync,
        "group created with config"
    );
    let next_slot = group
        .local_replica()
        .highest_seen_slot()
        .max(group.local_replica().last_chosen_slot())
        .max(group.local_replica().contiguous_applied())
        .saturating_add(1)
        .max(1);
    group.set_next_slot(next_slot);
    if let Err(error) = super::member_routes::apply(&group, &config.config_root, store_id) {
        tracing::debug!(store_id, group_id, %error, "restored member routes are blocked pending verification");
    }
    Ok(group)
}
