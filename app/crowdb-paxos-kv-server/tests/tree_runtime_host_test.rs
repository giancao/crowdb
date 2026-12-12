// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use bytes::Bytes;
use crowdb_paxos_kv::cluster::PxLocalReplicaRole;
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv_server::recovery::startup::{create_group_with_wal, create_group_with_wal_on_runtime};
use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;

fn config(root: &std::path::Path) -> PaxosKvConfig {
    let mut config = PaxosKvConfig {
        wal_backend: "mem-block".to_owned(),
        crowtree_store_kind: "mem-block".to_owned(),
        wal_root: root.join("wal"),
        config_root: root.join("config"),
        data_root: root.join("tree"),
        log_dir: root.join("log").to_string_lossy().into_owned(),
        ..Default::default()
    };
    config.tree_runtime.host.workers = Some(1);
    config
}

#[test]
fn incompatible_proposal_window_is_rejected_before_startup() {
    let mut config = PaxosKvConfig::default();
    config.tree_runtime.tree.cpu_queue_limit = Some(16);
    let Err(error) = PaxosKvStoreRegistry::try_with_config(config) else {
        panic!("proposal window must fit its paid Tree lane");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("max_inflight_proposals"));
}

#[tokio::test(flavor = "current_thread")]
async fn standalone_constructor_uses_runtime_without_a_mode_flag() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("tree-runtime-host");
    let registry = PaxosKvStoreRegistry::try_with_config(config(root.path())).unwrap();
    let result = create_group_with_wal(
        1,
        1,
        1,
        PxLocalReplicaRole::Leader,
        &registry.config,
        Arc::clone(&registry.wal_backend),
        registry.crowtree_store_kind,
    )
    .await;
    let group = result.unwrap();
    let engine = group.local_replica().learner.engine();
    assert!(engine.requires_contiguous_apply());
    let permit = engine.admit_proposal(Bytes::new().into()).await.unwrap().unwrap();
    permit.apply(1).await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn every_group_uses_the_same_registry_owned_native_host() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("tree-runtime-host");
    let registry = PaxosKvStoreRegistry::try_with_config(config(root.path())).unwrap();
    let mut groups = Vec::new();
    for group_id in 1..=2 {
        groups.push(
            create_group_with_wal_on_runtime(
                1,
                group_id,
                1,
                PxLocalReplicaRole::Leader,
                &registry.config,
                Arc::clone(&registry.wal_backend),
                registry.crowtree_store_kind,
                registry.tree_runtime.clone(),
            )
            .await
            .unwrap(),
        );
    }
    for group in &groups {
        let engine = group.local_replica().learner.engine();
        assert!(engine.requires_contiguous_apply());
        let permit = engine.admit_proposal(Bytes::new().into()).await.unwrap().unwrap();
        permit.apply(1).await.unwrap();
    }
    registry.tree_runtime.stop_admission();
    for group in &groups {
        // This one host transition must be visible in both independent Trees.
        assert!(group
            .local_replica()
            .learner
            .engine()
            .admit_proposal(Bytes::new().into())
            .await
            .is_err());
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "current_thread")]
async fn host_awaits_block_tree_release_before_reopening_persistent_data() {
    use crowdb_paxos_kv::cluster::{PaxosKvServer, PxKvStore};
    use crowdb_paxos_kv::kv::CrowdbTreeEngine;
    use crowdb_paxos_kv_server::recovery::startup::store_crowdb_tree_path;
    use crowdb_paxos_kv_server::shutdown::{release_hosted_trees, shutdown_stores};

    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("tree-runtime-close");
    let mut options = config(root.path());
    options.crowtree_store_kind = "block".to_owned();
    let registry = Arc::new(PaxosKvStoreRegistry::try_with_config(options.clone()).unwrap());
    let runtime = registry.tree_runtime.clone();
    let group = create_group_with_wal_on_runtime(
        1,
        1,
        1,
        PxLocalReplicaRole::Leader,
        &registry.config,
        registry.wal_backend.clone(),
        registry.crowtree_store_kind,
        runtime.clone(),
    )
    .await
    .unwrap();
    let engine = group
        .local_replica()
        .learner
        .engine()
        .as_any()
        .downcast_ref::<CrowdbTreeEngine>()
        .unwrap();
    let tree = engine.handle();
    let release = tree.page_store_release_service().unwrap();
    tree.apply_put(1, b"key", b"value").unwrap();
    drop(tree);
    let store = Arc::new(PxKvStore::new(1, "127.0.0.1:0".parse().unwrap()));
    store.add_group_without_election(group);
    store.start().await.unwrap();
    registry.add_store(1, &store);
    drop(store);
    let report = shutdown_stores(&registry).await;
    assert!(report.is_clean(), "{:?}", report.errors);
    let report = tokio::time::timeout(std::time::Duration::from_secs(5), release_hosted_trees(registry))
        .await
        .unwrap();
    assert!(report.is_clean(), "{:?}", report.errors);
    assert_eq!(runtime.snapshot().unwrap().bindings, 0);
    tokio::time::timeout(std::time::Duration::from_millis(100), release.shutdown())
        .await
        .unwrap();

    let directory = store_crowdb_tree_path(&options.data_root, 1, 1);
    let canonical = directory.join("1-1.blk-0000");
    let old_name = directory.join("1-1.blk-0000old");
    tokio::fs::rename(&canonical, &old_name).await.unwrap();

    let reopened = PaxosKvStoreRegistry::try_with_config(options).unwrap();
    let group = create_group_with_wal_on_runtime(
        1,
        1,
        1,
        PxLocalReplicaRole::Leader,
        &reopened.config,
        reopened.wal_backend.clone(),
        reopened.crowtree_store_kind,
        reopened.tree_runtime.clone(),
    )
    .await
    .unwrap();
    let engine = group
        .local_replica()
        .learner
        .engine()
        .as_any()
        .downcast_ref::<CrowdbTreeEngine>()
        .unwrap();
    let tree = engine.handle();
    assert_eq!(tree.get(b"key").unwrap(), Some((1, b"value".to_vec())));
    assert!(old_name.exists());
    assert!(!canonical.exists());
    let release = tree.page_store_release_service().unwrap();
    drop(group);
    let close = Arc::try_unwrap(tree).unwrap().begin_close().unwrap();
    close.wait().await.unwrap();
    release.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_intervals_restore_sealed_wal_and_quarantine_an_active_vote(
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_paxos_kv::{
        common::config::LocalIntervalConfig,
        wal::{local_host::format_empty_intervals, WALRecord},
    };
    use crowdb_paxos_kv_server::recovery::restore::{scan_backend_groups, LocalGroup};
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("local-volume-host");
    let mut cfg = config(tmp.path());
    cfg.wal_backend = "local-volume".into();
    cfg.crowtree_store_kind = "block".into();
    cfg.node.wal_backend = cfg.wal_backend.clone();
    cfg.node.kv_backend = "block".into();
    cfg.wal.wal_segment_size = 64 * 1024;
    for i in 1..=2 {
        let path = tmp.path().join(format!("node-disk{i}"));
        std::fs::File::create(&path)?.set_len(16 * 1024 * 1024)?;
        cfg.node.local_intervals.push(LocalIntervalConfig {
            path,
            start: 4096,
            end: 16 * 1024 * 1024 - 4096,
            alignment: 4096,
            block_bytes: 16384,
            uuid: [i; 16],
        });
    }
    assert!(PaxosKvStoreRegistry::try_with_config(cfg.clone()).is_err());
    format_empty_intervals(&cfg.node.local_intervals)?;
    assert!(format_empty_intervals(&cfg.node.local_intervals).is_err());
    let registry = PaxosKvStoreRegistry::try_with_config(cfg.clone())?;
    assert!(scan_backend_groups(&registry).await?.is_empty());
    let start = |r: &PaxosKvStoreRegistry| {
        let (cfg, backend, kind, runtime) = (
            r.config.clone(),
            r.wal_backend.clone(),
            r.crowtree_store_kind,
            r.tree_runtime.clone(),
        );
        async move {
            create_group_with_wal_on_runtime(
                1,
                11,
                1,
                PxLocalReplicaRole::Follower,
                &cfg,
                backend,
                kind,
                runtime,
            )
            .await
        }
    };
    let first = start(&registry).await?;
    assert_eq!(
        scan_backend_groups(&registry).await?,
        vec![LocalGroup {
            store_id: 1,
            group_id: 11
        }]
    );
    let wal = first.local_replica().wal().unwrap();
    // A term of the group's first membership epoch.
    let term = crowdb_paxos_kv::paxos::membership_epoch_floor(1) + 7;
    wal.append(&WALRecord::from_vote_granted(11, term, 28)).await?;
    wal.seal_all().await?;
    drop(first);
    drop(registry);
    assert_missing_disk_rejects_startup(&cfg)?;
    let registry = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match PaxosKvStoreRegistry::try_with_config(cfg.clone()) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => tokio::task::yield_now().await,
                r => break r,
            }
        }
    })
    .await??;
    let restored = start(&registry).await?;
    assert_eq!(restored.local_replica().current_term_snapshot(), term);
    assert_eq!(restored.local_replica().voted_for(), Some(28));
    let wal = restored.local_replica().wal().unwrap();
    wal.append(&WALRecord::from_vote_granted(11, 8, 29)).await?;
    snapshot_active_wal(wal, &mut cfg, tmp.path()).await?;
    drop(restored);
    drop(registry);
    let registry = PaxosKvStoreRegistry::try_with_config(cfg.clone())?;
    assert_unsealed_vote_on_disk(&registry).await?;
    let error = start(&registry).await.unwrap_err();
    assert!(
        error.to_string().contains("replica 1 requires replacement"),
        "{error}"
    );
    assert_eq!(scan_backend_groups(&registry).await?.len(), 1);
    assert!(!cfg.wal_root.join("store1/group11").exists());
    Ok(())
}

#[cfg(unix)]
async fn snapshot_active_wal(
    wal: &crowdb_paxos_kv::wal::WalEngine,
    cfg: &mut PaxosKvConfig,
    root: &std::path::Path,
) -> std::io::Result<()> {
    wal.flush_all().await?;
    // Capture the durable media while the writers are idle and the vote is
    // still unsealed. Closing a live writer can seal its segment.
    for (index, disk) in cfg.node.local_intervals.iter_mut().enumerate() {
        let snapshot = root.join(format!("crash-disk{index}"));
        std::fs::copy(&disk.path, &snapshot)?;
        disk.path = snapshot;
    }
    Ok(())
}

#[cfg(unix)]
async fn assert_unsealed_vote_on_disk(registry: &PaxosKvStoreRegistry) -> std::io::Result<()> {
    use crowdb_paxos_kv::wal::{replay::replay_group, IoBackend};
    let IoBackend::LocalHost(host) = registry.wal_backend.as_ref() else {
        unreachable!()
    };
    let (set, _) = host.group(1, 11, 1, registry.config.wal.wal_segment_size, false)?;
    let paths = set.pipeline_paths().to_vec();
    let replay = replay_group(&Arc::new(IoBackend::LocalVolumes(set)), &paths, 11).await?;
    assert!(replay
        .pending_entries
        .iter()
        .any(|p| p.unsealed && p.entry.vote == Some((8, 29))));
    Ok(())
}

#[cfg(unix)]
fn assert_missing_disk_rejects_startup(cfg: &PaxosKvConfig) -> std::io::Result<()> {
    // Boot with the original configuration but one physical medium absent.
    // The registry must fail before it can publish a voting replica.
    let medium = &cfg.node.local_intervals[1].path;
    let offline = medium.with_file_name("disconnected");
    std::fs::rename(medium, &offline)?;
    let failed = PaxosKvStoreRegistry::try_with_config(cfg.clone())
        .err()
        .expect("missing interval");
    assert_eq!(failed.kind(), std::io::ErrorKind::NotFound, "{failed}");
    assert!(!medium.exists());
    std::fs::rename(offline, medium)?;
    Ok(())
}

#[cfg(unix)]
async fn lose_active_vote(
    root: &std::path::Path,
) -> Result<(PaxosKvConfig, crowdb_paxos_kv::wal::WalConfig), Box<dyn std::error::Error>> {
    use crowdb_common::local_disk::{open_local_disk, LocalStore::Wal, LocalVolume};
    use crowdb_paxos_kv::{
        common::config::LocalIntervalConfig,
        wal::{
            local_host::{format_empty_intervals, LocalHost},
            IoBackend, WALRecord, WalEngine,
        },
    };
    let mut cfg = config(root);
    cfg.wal_backend = "local-volume".into();
    cfg.node.wal_backend = cfg.wal_backend.clone();
    cfg.crowtree_store_kind = "block".into();
    cfg.node.kv_backend = "block".into();
    let path = root.join("disk");
    let bytes = 4 * 1024 * 1024;
    std::fs::File::create(&path)?.set_len(bytes)?;
    cfg.node.local_intervals = vec![LocalIntervalConfig {
        path,
        start: 4096,
        end: bytes - 4096,
        block_bytes: 16384,
        alignment: 4096,
        uuid: [9; 16],
    }];
    cfg.wal.wal_segment_size = 16384;
    format_empty_intervals(&cfg.node.local_intervals)?;
    let host = LocalHost::open(&cfg.node.local_intervals, &cfg.wal_root)?;
    let (set, tree) = host.group(3, 11, 1, 16384, true)?;
    drop(tree);
    let mut wal_cfg = cfg.wal.clone();
    wal_cfg.wal_disks = set.pipeline_paths().to_vec();
    let wal = WalEngine::create(Arc::new(IoBackend::LocalVolumes(set)), wal_cfg.clone(), 11).await?;
    let vote = wal.append(&WALRecord::from_vote_granted(11, 7, 2)).await?;
    snapshot_active_wal(&wal, &mut cfg, root).await?;
    drop(wal);
    drop(host);
    let interval = &cfg.node.local_intervals[0];
    let disk = open_local_disk(
        &interval.path,
        std::slice::from_ref(&(interval.start..interval.end)),
        interval.alignment,
        true,
    )?
    .remove(0);
    let v = LocalVolume::open(disk)?;
    let id = v.instances(Wal).next().unwrap().0;
    let block = v.binding(Wal, id, vote.segment_id)?;
    block.write_at(0, &[0; 4096])?;
    block.sync()?;
    Ok((cfg, wal_cfg))
}

#[cfg(unix)]
async fn reboot_sealed_peer(
    root: &std::path::Path,
    replica_id: u64,
    listener: std::net::TcpListener,
    membership: &crowdb_paxos_kv::cluster::group_config::PxGroupConfig,
    chosen: &crowdb_paxos_kv::paxos::roles::PxLogEntry,
) -> std::io::Result<Arc<crowdb_paxos_kv::cluster::PxKvStore>> {
    use crowdb_paxos_kv::{
        cluster::{group::PxGroup, PxKvStore, PxLocalReplica},
        paxos::roles::PxAcceptReply,
        wal::{replay::replay_group, IoBackend, WalEngine},
    };
    let root = root.join(format!("healthy-{replica_id}"));
    let addr = listener.local_addr()?;
    drop(listener);
    let cfg = crowdb_paxos_kv::wal::WalConfig::with_root(root.clone());
    let wal = WalEngine::create(Arc::new(IoBackend::block_device()), cfg, 11).await?;
    let mut original = PxLocalReplica::new(replica_id, PxLocalReplicaRole::Follower);
    original.set_wal(wal.clone());
    assert!(matches!(
        original.on_accept(chosen).await,
        PxAcceptReply::Accepted { .. }
    ));
    wal.seal_all().await?;
    drop(original);
    drop(wal);
    let replay = replay_group(&Arc::new(IoBackend::block_device()), &[root], 11).await?;
    assert!(replay
        .pending_entries
        .iter()
        .all(|p| !p.unsealed || p.entry.record_count == 0));
    let restored =
        PxLocalReplica::restore_from_replay(replica_id, PxLocalReplicaRole::Follower, &replay).await?;
    let mut group = PxGroup::new(11, restored);
    group.apply_config(membership);
    let store = Arc::new(PxKvStore::new(3, addr));
    store.add_group_without_election(group);
    Ok(store)
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn isolated_zero_tail_recovers_when_the_other_voter_starts_later(
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_paxos_kv::{
        cluster::{
            group_config::{PxGroupConfig, PxGroupMember},
            node_config::NodeConfigStore,
            PaxosKvServer,
        },
        paxos::roles::{PxBallot, PxLogEntry},
        wal::{replay::replay_group, IoBackend, WALRecord},
    };
    use crowdb_paxos_kv_server::recovery::restore::{load_local_groups, scan_backend_groups};
    use std::{net::TcpListener, time::Duration};
    let _ = crowdb_common::logging::init_console_logging("warn");
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("late-wal-repair-peer");
    let (cfg, wal_cfg) = lose_active_vote(tmp.path()).await?;
    let listeners = [
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
    ];
    let [b, c] = listeners;
    let membership = PxGroupConfig {
        group_id: 11,
        members: vec![
            PxGroupMember {
                replica_id: 1,
                endpoint: String::new(),
                voting: true,
            },
            PxGroupMember {
                replica_id: 2,
                endpoint: b.local_addr()?.to_string(),
                voting: true,
            },
            PxGroupMember {
                replica_id: 3,
                endpoint: c.local_addr()?.to_string(),
                voting: true,
            },
        ],
        ..Default::default()
    };
    NodeConfigStore::new(&cfg.config_root)
        .save_group(3, &membership, 1)
        .await?;
    let chosen = PxLogEntry {
        slot: 1031,
        term: 7,
        ballot: PxBallot::new(1, 2),
        payload: Bytes::from_static(b"chosen payload").into(),
    };
    // Both peers reboot from a sealed WAL. C's listener starts only after A
    // has attempted the first range query against B alone.
    let peer_b = reboot_sealed_peer(tmp.path(), 2, b, &membership, &chosen).await?;
    let peer_c = reboot_sealed_peer(tmp.path(), 3, c, &membership, &chosen).await?;
    peer_b.start().await?;
    let registry = Arc::new(PaxosKvStoreRegistry::try_with_config(cfg)?);
    let IoBackend::LocalHost(host) = registry.wal_backend.as_ref() else {
        unreachable!()
    };
    let (set, _) = host.group(3, 11, 1, 16384, false)?;
    // Retain a read handle to the WAL. Repair releases its Tree writer asynchronously.
    let backend = Arc::new(IoBackend::LocalVolumes(set));
    let replay = replay_group(&backend, &wal_cfg.wal_disks, 11).await?;
    assert!(replay.records.is_empty());
    assert!(replay
        .pending_entries
        .iter()
        .any(|e| e.unsealed && e.entry.segment_id == 1 && e.entry.record_count == 0));
    load_local_groups(&scan_backend_groups(&registry).await?, &registry).await?;
    assert!(registry
        .damaged_group(3, 11)
        .expect("the zeroed active WAL must isolate this replica")
        .reason
        .contains("trusted quorum false"));
    assert!(registry.get_store(3).unwrap().get_group(11).is_none());
    peer_c.start().await?;
    tokio::time::timeout(Duration::from_secs(15), async {
        while !registry
            .damaged_group(3, 11)
            .unwrap()
            .reason
            .contains("trusted quorum true")
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| {
        std::io::Error::other(format!(
            "repair did not finish: {:?}",
            registry.damaged_group(3, 11)
        ))
    })?;
    let replay = replay_group(&backend, &wal_cfg.wal_disks, 11).await?;
    assert_eq!(replay.records, [WALRecord::from_accepted(11, &chosen)]);
    assert!(replay
        .pending_entries
        .iter()
        .any(|e| e.unsealed && e.entry.segment_id == 1));
    assert!(registry.get_store(3).unwrap().get_group(11).is_none());
    for store in [peer_b, peer_c, registry.get_store(3).unwrap()] {
        store.shutdown(Duration::from_secs(2)).await;
    }
    Ok(())
}
