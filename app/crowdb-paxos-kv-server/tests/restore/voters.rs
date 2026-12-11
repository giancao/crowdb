// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_paxos_kv::{
    cluster::{
        group::PxGroup,
        group_config::{PxGroupConfig, PxGroupMember},
        group_operations::{KvGroupMutation, KvGroupOperations},
        node_config::NodeConfigStore,
        PxKvStore,
    },
    common::config::PaxosKvConfig,
    wal::{IoBackend, WalConfig, WalEngine},
};
use crowdb_paxos_kv_server::{
    recovery::{
        restore::{groups_to_restore, load_local_groups, scan_backend_groups},
        startup::store_wal_root,
    },
    store_registry::PaxosKvStoreRegistry,
};
use std::{net::TcpListener, path::Path, sync::Arc, time::Duration};

pub(super) const WAIT: Duration = Duration::from_secs(12);

pub(super) fn config(root: &Path, id: u64) -> PaxosKvConfig {
    let dir = root.join(format!("voter-{id}"));
    let mut config = PaxosKvConfig {
        wal_root: dir.join("wal"),
        config_root: dir.join("conf"),
        data_root: dir.join("tree"),
        wal_backend: "file".into(),
        crowtree_store_kind: "block".into(),
        ..PaxosKvConfig::for_tests()
    };
    config.tree_runtime.host.workers = Some(1);
    // Voter 1 reaches its election deadline first, including after the crash.
    config.election.election_min_ms = if id == 1 { 250 } else { 30_000 };
    config.election.election_max_ms = config.election.election_min_ms + 100;
    config.election.maintenance_tick_ms = 60_000;
    config
}

pub(super) async fn open(cfg: PaxosKvConfig) -> Arc<PxKvStore> {
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(cfg));
    let scanned = scan_backend_groups(&registry).await.unwrap();
    let groups = groups_to_restore(&registry, &scanned, false).await.unwrap();
    assert_eq!(groups.len(), 1);
    load_local_groups(&groups, &registry).await.unwrap();
    registry.get_store(0).unwrap()
}

pub(super) async fn elect(group: &Arc<PxGroup>) {
    tokio::time::timeout(WAIT, async {
        while !group.local_replica().is_leader() || !group.leader_read_ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("voter 1 wins a real majority and recovers its prefix");
}

pub(super) async fn put(
    store: &Arc<PxKvStore>,
    key: &'static [u8],
    value: &'static [u8],
) -> Result<u64, String> {
    let ops = KvGroupOperations::new(store.get_group(1).unwrap(), 1 << 20);
    ops.write(
        &[KvGroupMutation::Put {
            key: key.into(),
            value: value.into(),
        }],
        None,
    )
    .await
    .map(|write| write.chosen_slot)
    .map_err(|e| format!("{e:?}"))
}

pub(super) async fn voters(root: &Path) -> Vec<Arc<PxKvStore>> {
    let mut listeners = Vec::new();
    for _ in 1..=3 {
        listeners.push(TcpListener::bind(("127.0.0.1", 0)).unwrap());
    }
    let membership = PxGroupConfig {
        group_id: 1,
        members: listeners
            .iter()
            .enumerate()
            .map(|(i, l)| PxGroupMember {
                replica_id: i as u64 + 1,
                endpoint: l.local_addr().unwrap().to_string(),
                voting: true,
            })
            .collect(),
        ..Default::default()
    };
    let mut stores = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let id = i as u64 + 1;
        let cfg = config(root, id);
        NodeConfigStore::new(&cfg.config_root)
            .save_group(0, &membership, id)
            .await
            .unwrap();
        let disk = WalConfig::with_root(store_wal_root(&cfg.wal_root, 0));
        drop(
            WalEngine::create(Arc::new(IoBackend::File), disk, 1)
                .await
                .unwrap(),
        );
        drop(listener);
        stores.push(open(cfg).await);
    }
    stores
}

// Copies leave the live voter and the reference journal untouched in each run.
pub(super) fn copy(from: &Path, to: &Path) {
    assert!(std::process::Command::new("cp")
        .args(["-a", "--reflink=auto"])
        .arg(from)
        .arg(to)
        .status()
        .unwrap()
        .success());
}
