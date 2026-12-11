// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Groups whose journal was found damaged at startup.
//!
//! The journal holds what the replica promised, accepted and voted. A
//! replica that lost part of it must not answer under its identity again,
//! so the group is not created: it is listed as damaged until an operator
//! removes the replica or replaces it under a new replica id.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tracing::warn;

use crowdb_paxos_kv::cluster::node_config::NodeConfigStore;
use crowdb_paxos_kv::paxos::roles::SlotIndex;
use crowdb_paxos_kv::wal::replay::{journal_damage, replay_group_after, ReplayResult};
use crowdb_paxos_kv::wal::IoBackend;

use crate::store_registry::PaxosKvStoreRegistry;

/// Replays that must report the same damage before it is believed.
const REPLAY_ATTEMPTS: usize = 3;
const REPLAY_INTERVAL: Duration = Duration::from_millis(500);

/// Why the local replica is currently out of service.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryFailure {
    Journal,
    Tree,
}

/// A group this node hosts but cannot start.
#[derive(Clone, Debug)]
pub struct DamagedGroup {
    pub store_id: u64,
    pub group_id: u64,
    /// The replica id the node holds for the group.
    pub replica_id: u64,
    /// The damaged segments and what is wrong with each.
    pub reason: String,
    pub detected_unix_ms: u64,
    pub failure: RecoveryFailure,
    pub(crate) medium: Option<Arc<crowdb_tree_ffi::PageStore>>,
}

/// Replay a group's journal. A replay that reports damage is run again:
/// only data that reads the same and is invalid every time is damage.
///
/// # Errors
/// Returns the damage when every attempt reports the same one. A read error
/// of any attempt, or attempts that report different damage, are returned
/// as errors that carry no damage: the device cannot be read reliably.
pub async fn replay_confirmed(
    backend: &Arc<IoBackend>,
    disks: &[PathBuf],
    group_id: u64,
    covered: SlotIndex,
) -> io::Result<ReplayResult> {
    let first = match replay_group_after(backend, disks, group_id, covered).await {
        Ok(replay) => return Ok(replay),
        Err(error) => error,
    };
    let Some(damage) = journal_damage(&first).cloned() else {
        return Err(first);
    };
    for attempt in 1..REPLAY_ATTEMPTS {
        tokio::time::sleep(REPLAY_INTERVAL).await;
        match replay_group_after(backend, disks, group_id, covered).await {
            Ok(replay) => {
                warn!(
                    g = group_id,
                    attempt, "the journal replayed after it had read as damaged: {damage}"
                );
                return Ok(replay);
            }
            Err(error) => match journal_damage(&error) {
                Some(again) if *again == damage => {}
                Some(again) => {
                    return Err(io::Error::other(format!(
                        "the journal of group {group_id} reads differently each time: {}; then {}",
                        damage.summary(),
                        again.summary()
                    )));
                }
                None => return Err(error),
            },
        }
    }
    Err(first)
}

/// The directory the journal of a replica is renamed to when it is set
/// aside: `group{G}.damaged-r{R}-{unix_ms}`. The restore scan reads
/// `group{G}` only.
fn set_aside_prefix(group_id: u64, replica_id: u64) -> String {
    format!("group{group_id}.damaged-r{replica_id}-")
}

/// Set the journal of a group aside: its directory is renamed and no restore
/// reads it again. The replica identity that wrote it cannot come back.
/// Returns the new path, or `None` when the group has no journal directory.
///
/// # Errors
/// Returns the rename's or the directory sync's IO error.
pub async fn set_journal_aside(
    backend: &IoBackend,
    wal_root: &Path,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> io::Result<Option<PathBuf>> {
    if let IoBackend::LocalHost(host) = backend {
        return Ok(host.archive(store_id, group_id, replica_id)?.then(|| {
            super::startup::store_wal_root(wal_root, store_id)
                .join(format!("group{group_id}.damaged-r{replica_id}"))
        }));
    }
    let store_root = super::startup::store_wal_root(wal_root, store_id);
    let journal = store_root.join(format!("group{group_id}"));
    let aside = store_root.join(format!("{}{}", set_aside_prefix(group_id, replica_id), unix_ms()));
    match backend.rename_dir(&journal, &aside).await {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // A previous attempt can leave the rename visible without making
            // it durable. Confirm it before the caller retires the identity.
            if let Err(error) = backend.sync_dir(&store_root).await {
                if error.kind() != io::ErrorKind::NotFound {
                    return Err(error);
                }
            }
            return Ok(None);
        }
        Err(error) => return Err(error),
    }
    backend.sync_dir(&store_root).await?;
    warn!(
        s = store_id,
        g = group_id,
        journal = %aside.display(),
        "the damaged journal was set aside; it is kept until an operator deletes it"
    );
    Ok(Some(aside))
}

/// The replica id of a group this node must give up before the group can be
/// removed or joined again: the group is listed as damaged, or the journal
/// of the replica the node still records was set aside and a crash kept the
/// rest from finishing.
///
/// # Errors
/// Returns an IO error if the node config or the WAL directory cannot be read.
pub async fn replica_to_give_up(
    registry: &PaxosKvStoreRegistry,
    store_id: u64,
    group_id: u64,
) -> io::Result<Option<u64>> {
    if let Some(damaged) = registry.damaged_group(store_id, group_id) {
        return Ok(Some(damaged.replica_id));
    }
    let config = NodeConfigStore::new(&registry.config.config_root).load().await?;
    let Some(entry) = config.group(store_id, group_id) else {
        return Ok(None);
    };
    let set_aside = journal_was_set_aside(
        &registry.wal_backend,
        &registry.config.wal_root,
        store_id,
        group_id,
        entry.replica_id,
    )
    .await?;
    Ok(set_aside.then_some(entry.replica_id))
}

/// Whether the journal of `replica_id` of a group was set aside: the group
/// has no journal directory and a directory renamed for that replica
/// exists. Such a replica gave its journal up; the journal is not missing.
///
/// # Errors
/// Returns an IO error if the WAL directory cannot be read.
pub async fn journal_was_set_aside(
    backend: &IoBackend,
    wal_root: &Path,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> io::Result<bool> {
    if let IoBackend::LocalHost(host) = backend {
        return host.archived(store_id, group_id, replica_id);
    }
    let store_root = super::startup::store_wal_root(wal_root, store_id);
    if backend.exists(store_root.join(format!("group{group_id}"))).await || !backend.exists(&store_root).await
    {
        return Ok(false);
    }
    let prefix = set_aside_prefix(group_id, replica_id);
    Ok(backend.read_dir(&store_root).await?.iter().any(|path| {
        path.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(&prefix))
    }))
}

/// Milliseconds since the Unix epoch, for reports.
pub(crate) fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}
