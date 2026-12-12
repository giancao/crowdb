// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Restore mode: rebuild stores/groups from local disk on restart.
//!
//! When group 0 is present on disk (`<wal_root>/store0/group0`), the
//! server boots in restore mode: it scans `<wal_root>` for every
//! `store{S}/group{G}` directory, loads each via
//! [`crate::recovery::startup::create_group_with_wal_on_runtime`] (which replays the WAL,
//! opens the crowdb-tree engine, and applies the persisted membership
//! from `node-config.json` — including remote-replica endpoints), and
//! starts the stores. No `node.stores`/`node.groups` keys are needed;
//! local disk is the source of truth for which stores/groups this node
//! hosts. Group 0 is consulted afterward by
//! [`crate::recovery::reconcile::reconcile_with_group0`] as verification and as
//! the fallback when `node-config.json` is missing/stale for a group.

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use tracing::{debug, error, info, warn};

use crowdb_paxos_kv::cluster::local_replica::PxLocalReplicaRole;
use crowdb_paxos_kv::cluster::node_config::NodeConfigStore;
use crowdb_paxos_kv::cluster::paxos_kv_server::PaxosKvServer;
use crowdb_paxos_kv::cluster::px_kv_store::PxKvStore;
use crowdb_paxos_kv::wal::replay::journal_damage;
use crowdb_paxos_kv::wal::IoBackend;

use super::damaged::{journal_was_set_aside, unix_ms, DamagedGroup, RecoveryFailure};
use super::startup::{create_group_with_wal_on_runtime, remove_group_dirs, store_wal_root};
use crate::mgmt::persisted_port_for_store;
use crate::store_registry::PaxosKvStoreRegistry;

/// A local `(store_id, group_id)` pair discovered by scanning `waldata`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalGroup {
    pub store_id: u64,
    pub group_id: u64,
}

/// Enumerate WAL directories from the configured backing medium.
/// # Errors
/// Returns a failed disk enumeration or directory read.
pub async fn scan_backend_groups(registry: &PaxosKvStoreRegistry) -> io::Result<Vec<LocalGroup>> {
    if let IoBackend::LocalHost(host) = registry.wal_backend.as_ref() {
        return Ok(host
            .groups()?
            .into_iter()
            .map(|(store_id, group_id)| LocalGroup { store_id, group_id })
            .collect());
    }
    scan_local_groups(&registry.config.wal_root).await
}

/// Scan `<wal_root>` for `store{S}/group{G}` directories.
///
/// Returns the list sorted by `(store_id, group_id)`. Empty if
/// `wal_root` does not exist or contains no matching entries.
///
/// # Errors
/// Returns an IO error if `wal_root` cannot be read.
pub async fn scan_local_groups(wal_root: &Path) -> io::Result<Vec<LocalGroup>> {
    let mut out: Vec<LocalGroup> = Vec::new();
    let mut entries = match tokio::fs::read_dir(wal_root).await {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e),
    };
    while let Some(store_entry) = entries.next_entry().await? {
        let store_name = store_entry.file_name();
        let store_name = store_name.to_string_lossy();
        let Some(store_id) = parse_store_dir(&store_name) else {
            debug!(entry = %store_name, "scan: skip non-store entry in waldata");
            continue;
        };
        if !store_entry.file_type().await?.is_dir() {
            continue;
        }
        let mut group_entries = tokio::fs::read_dir(store_entry.path()).await?;
        while let Some(group_entry) = group_entries.next_entry().await? {
            let group_name = group_entry.file_name();
            let group_name = group_name.to_string_lossy();
            let Some(group_id) = parse_group_dir(&group_name) else {
                debug!(s = store_id, entry = %group_name, "scan: skip non-group entry");
                continue;
            };
            if !group_entry.file_type().await?.is_dir() {
                continue;
            }
            out.push(LocalGroup { store_id, group_id });
        }
    }
    out.sort_by_key(|g| (g.store_id, g.group_id));
    Ok(out)
}

/// True if `<wal_root>/store0/group0` exists (group 0 is on disk).
#[must_use]
pub fn group0_exists(wal_root: &Path) -> bool {
    wal_root.join("store0").join("group0").exists()
}

/// The groups a restore brings up: `scanned`, the journal directories found,
/// held against the group entries of `node-config.json`. An entry says
/// which replica of a group this node hosts; the journal directory is that
/// replica's journal. A creation writes the entry before the directory and
/// a removal removes the entry before the directory, so:
///
/// - entry and directory: the group is restored;
/// - a directory without an entry: a removal that did not complete. Its
///   Tree and journal directories are deleted;
/// - entry and directory, and the node's ownership of the group is
///   retired: a removal that stopped before it removed the entry. It is
///   completed;
/// - an entry that names only the local replica, without a directory: a
///   creation that did not complete. Nothing is restored;
/// - an entry that names other members, without a directory: the replica's
///   journal is missing. What it promised, accepted and voted cannot be
///   read, so the node does not start. A journal that was set aside for
///   that replica is not missing.
///
/// With `system_cleanup_pending` store 0 takes no part: its cleanup deals
/// with what it left. A journal kept in memory is gone with the process;
/// with that backend `scanned` is returned as it is.
///
/// # Errors
/// Returns an error that names every replica whose journal is missing; an
/// error when journal directories exist and `node-config.json` does not,
/// because the replica each belongs to is then unknown; and the IO error of
/// a leftover that could not be deleted.
pub async fn groups_to_restore(
    registry: &PaxosKvStoreRegistry,
    scanned: &[LocalGroup],
    system_cleanup_pending: bool,
) -> Result<Vec<LocalGroup>, String> {
    let considered = |store_id: u64| !(system_cleanup_pending && store_id == 0);
    let scanned: Vec<LocalGroup> = scanned
        .iter()
        .copied()
        .filter(|group| considered(group.store_id))
        .collect();
    if matches!(*registry.wal_backend, IoBackend::MemBlock(_)) {
        return Ok(scanned);
    }
    let config = &registry.config;
    let root = &config.config_root;
    let entries = NodeConfigStore::new(root);
    let read = |error: io::Error| format!("restore: cannot read {}: {error}", root.display());
    if !entries.exists().await.map_err(read)? {
        if scanned.is_empty() {
            return Ok(scanned);
        }
        return Err(format!(
            "restore: {} holds {} journal directories and {}/node-config.json does not exist: the \
             replica each of them belongs to is unknown. Nothing was changed.",
            config.wal_root.display(),
            scanned.len(),
            root.display()
        ));
    }
    let recorded = entries.load().await.map_err(read)?;

    // Checked before anything is deleted: a node that does not start leaves
    // its disk as it was.
    let missing = missing_journals(registry, &recorded, &scanned, &considered).await?;
    if !missing.is_empty() {
        return Err(format!(
            "restore: the journal of {} is missing. A replica without its journal cannot answer under \
             its identity. Restore the directory and start again, or treat the node as lost.",
            missing.join(", ")
        ));
    }
    let mut restore = Vec::new();
    for group in &scanned {
        let (store_id, group_id) = (group.store_id, group.group_id);
        let failed = |error: &dyn std::fmt::Display| {
            format!("restore: the removal of store {store_id} group {group_id} cannot be completed: {error}")
        };
        let entry = recorded.group(store_id, group_id).is_some();
        let retired = crate::mgmt::group_creation::retired(root, store_id, group_id)
            .await
            .map_err(|error| failed(&error))?;
        if entry && !retired {
            restore.push(*group);
            continue;
        }
        warn!(
            s = store_id,
            g = group_id,
            entry,
            "restore: completing a removal that was interrupted; the group is not restored"
        );
        if entry {
            entries
                .remove_group(store_id, group_id)
                .await
                .map_err(|error| failed(&error))?;
        }
        remove_group_dirs(&registry.wal_backend, config, store_id, group_id)
            .await
            .map_err(|error| failed(&error))?;
        crate::mgmt::group_creation::complete_removal(root, store_id, group_id)
            .await
            .map_err(|error| failed(&error))?;
    }

    Ok(restore)
}

/// The replicas whose journal is missing: a group entry that names other
/// members, no journal directory among `scanned`, and no journal set aside
/// for the replica. Each is given as its ids and the path of its journal.
async fn missing_journals(
    registry: &PaxosKvStoreRegistry,
    recorded: &crowdb_paxos_kv::cluster::node_config::NodeConfig,
    scanned: &[LocalGroup],
    considered: &dyn Fn(u64) -> bool,
) -> Result<Vec<String>, String> {
    let config = &registry.config;
    let mut missing = Vec::new();
    for store in recorded.stores.iter().filter(|store| considered(store.store_id)) {
        for entry in &store.groups {
            let found = scanned
                .iter()
                .any(|group| group.store_id == store.store_id && group.group_id == entry.group_id);
            // An entry that names the local replica only was written by a
            // creation that got no further.
            let alone = entry
                .members
                .iter()
                .all(|member| member.replica_id == entry.replica_id);
            if found || (alone && !matches!(registry.wal_backend.as_ref(), IoBackend::LocalHost(_))) {
                continue;
            }
            let set_aside = journal_was_set_aside(
                &registry.wal_backend,
                &config.wal_root,
                store.store_id,
                entry.group_id,
                entry.replica_id,
            )
            .await
            .map_err(|error| format!("restore: cannot read {}: {error}", config.wal_root.display()))?;
            if !set_aside {
                let journal =
                    store_wal_root(&config.wal_root, store.store_id).join(format!("group{}", entry.group_id));
                missing.push(format!(
                    "store {} group {} replica {} ({})",
                    store.store_id,
                    entry.group_id,
                    entry.replica_id,
                    journal.display()
                ));
            }
        }
    }
    Ok(missing)
}

/// A store of this node with the registry's server settings, not started.
///
/// # Panics
/// Panics if `port` does not form a socket address, which the port pool and
/// the persisted port rule out.
fn new_store(registry: &PaxosKvStoreRegistry, store_id: u64, port: u16) -> Arc<PxKvStore> {
    let addr: SocketAddr = format!("0.0.0.0:{port}").parse().unwrap();
    debug!(s = store_id, bind_addr = %addr, "restore: creating PxKvStore");
    let mut store = PxKvStore::new(store_id, addr);
    store.rpc_workers = registry.rpc_workers;
    if let Some(ref mr) = registry.metrics_registry {
        store.set_metrics_registry(Arc::clone(mr));
    }
    store.cluster_id.clone_from(&registry.config.node.cluster_id);
    store.set_scan_byte_budget(registry.config.server.scan_byte_budget);
    store.set_peer_pool_size(registry.config.server.peer_pool_size);
    store.set_enable_nagle(registry.config.server.enable_nagle);
    store.set_quickack(registry.config.server.quickack);
    store.set_event_write(registry.config.server.event_write);
    store.set_send_queue_capacity(registry.config.server.send_queue_capacity);
    store.set_snapshot_source_config(
        registry.config.server.snapshot_chunk_bytes,
        registry.config.server.snapshot_source_sessions,
        registry.config.server.snapshot_session_lease_ms,
    );
    Arc::new(store)
}

/// Load every local store/group from disk and start them.
///
/// Groups `local_groups` by `store_id`, creates each `PxKvStore`
/// (port from the `node.rpc_ports` pool, else `persisted_port_for_store`,
/// else OS-assigned 0), then calls [`create_group_with_wal_on_runtime`] per group
/// with [`PxLocalReplicaRole::Follower`] (the election driver
/// promotes), `add_group`, `store.start()`, and registers the store.
/// A failed Tree open or confirmed journal damage isolates only that replica.
/// Its store remains reachable for management. Other restore failures propagate.
///
/// The local replica id of each group is read from its entry in
/// `node-config.json`, which the group's creation wrote before its journal
/// directory. [`groups_to_restore`] passes on groups that have an entry.
///
/// # Errors
/// Returns an error when a group has no entry or its entry cannot be read,
/// a group cannot be restored, or a store cannot be started. No partially
/// restored store is published.
///
/// # Panics
/// Panics if the computed bind address `"0.0.0.0:{port}"` fails to
/// parse as a `SocketAddr` (only possible if `port > 65535`, which
/// the port pool / persisted-port logic prevents).
pub async fn load_local_groups(
    local_groups: &[LocalGroup],
    registry: &Arc<PaxosKvStoreRegistry>,
) -> Result<(), String> {
    // Group by store_id, preserving scan (sorted) order.
    let mut by_store: Vec<(u64, Vec<u64>)> = Vec::new();
    for lg in local_groups {
        if let Some((_, groups)) = by_store.iter_mut().find(|(s, _)| *s == lg.store_id) {
            groups.push(lg.group_id);
        } else {
            by_store.push((lg.store_id, vec![lg.group_id]));
        }
    }

    for (store_id, group_ids) in by_store {
        let port = if let Some(port) = persisted_port_for_store(&registry.config.config_root, store_id).await
        {
            registry.claim_port(port);
            port
        } else {
            registry.next_port().unwrap_or(0)
        };
        let store = new_store(registry, store_id, port);

        let mut pending_repairs = Vec::new();
        for group_id in group_ids {
            // The identity a journal was written under is the one its
            // group entry records; no other may answer with that journal.
            let effective_replica_id = persisted_replica_id(&registry.config.config_root, store_id, group_id)
                .await
                .map_err(|error| {
                    format!(
                        "restore: failed to read persisted replica identity for store {store_id} \
                         group {group_id}: {error}"
                    )
                })?
                .ok_or_else(|| {
                    format!(
                        "restore: store {store_id} group {group_id} has a journal directory and no group \
                         entry in node-config.json"
                    )
                })?;
            debug!(
                s = store_id,
                g = group_id,
                replica = effective_replica_id,
                "restore: creating group from disk"
            );
            let group = match create_group_with_wal_on_runtime(
                store_id,
                group_id,
                effective_replica_id,
                PxLocalReplicaRole::Follower,
                &registry.config,
                registry.wal_backend.clone(),
                registry.crowtree_store_kind,
                registry.tree_runtime.clone(),
            )
            .await
            {
                Ok(group) => group,
                Err(error) => {
                    let (damage, retry) = classify_damage(&error);
                    if let Some((failure, reason)) = damage {
                        error!(s = store_id, g = group_id, replica = effective_replica_id, %reason, "replica is not running");
                        let damaged = DamagedGroup {
                            store_id,
                            group_id,
                            replica_id: effective_replica_id,
                            reason,
                            failure,
                            detected_unix_ms: unix_ms(),
                            medium: None,
                        };
                        registry.add_damaged(&damaged);
                        if retry {
                            pending_repairs.push(damaged);
                        }
                        continue;
                    }
                    return Err(format!(
                        "restore: failed to load store {store_id} group {group_id} from disk: {error}"
                    ));
                }
            };
            store.add_group(group);
        }

        if let Err(e) = store.start().await {
            return Err(format!(
                "restore: failed to start store {store_id} on port {port}: {e}"
            ));
        }

        info!(
            store_id,
            listen_addr = ?store.listen_addr(),
            group_count = store.group_count(),
            "restore: PxKvStore started from disk"
        );
        registry.add_store(store_id, &store);
        for damage in pending_repairs {
            super::segment_tail::retry_when_peers_return(registry, &damage);
        }
    }

    Ok(())
}

fn classify_damage(error: &io::Error) -> (Option<(RecoveryFailure, String)>, bool) {
    if let Some(damage) = journal_damage(error) {
        return (Some((RecoveryFailure::Journal, damage.summary())), false);
    }
    let cause = error.get_ref();
    if let Some(tail) = cause.and_then(|e| e.downcast_ref::<super::segment_tail::IsolatedTail>()) {
        return (Some((RecoveryFailure::Journal, error.to_string())), tail.retry);
    }
    if cause.is_some_and(<dyn std::error::Error + Send + Sync>::is::<super::startup::TreeOpenError>) {
        return (Some((RecoveryFailure::Tree, error.to_string())), false);
    }
    (None, false)
}

/// Parse `store{S}` → `S`. Returns `None` if the name does not match.
fn parse_store_dir(name: &str) -> Option<u64> {
    name.strip_prefix("store").and_then(|rest| rest.parse().ok())
}

/// Parse `group{G}` → `G`. Returns `None` if the name does not match.
fn parse_group_dir(name: &str) -> Option<u64> {
    name.strip_prefix("group").and_then(|rest| rest.parse().ok())
}

/// Read the persisted `replica_id` for `(store_id, group_id)` from
/// `node-config.json`. Returns `None` if the file or entry is missing.
///
/// A present but unreadable or invalid file is an error: a journal must not
/// be restored under an identity the node did not record for it.
pub(crate) async fn persisted_replica_id(
    config_root: &Path,
    store_id: u64,
    group_id: u64,
) -> io::Result<Option<u64>> {
    let store = NodeConfigStore::new(config_root);
    let config = store.load().await?;
    Ok(config.group(store_id, group_id).map(|g| g.replica_id))
}
