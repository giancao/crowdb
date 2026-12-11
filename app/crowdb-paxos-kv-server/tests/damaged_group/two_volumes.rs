// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    config, encode_put_payload, journal_damage, load_local_groups, replay_confirmed, source_member,
    IoBackend, Management, PaxosKvConfig, PaxosKvServer, PaxosKvStoreRegistry, ProposeResult, PxBallot,
    PxKvStore, PxLogEntry, WALRecord,
};
use bytes::Bytes;
use crowdb_paxos_kv::{common::config::LocalIntervalConfig, wal::local_host::format_empty_intervals};
use crowdb_paxos_kv_server::recovery::restore::{groups_to_restore, scan_backend_groups};
use reqwest::{Method, StatusCode};
use serde_json::json;
use std::{fs, io, os::unix::fs::FileExt, path::Path, sync::Arc, time::Duration};

const MARKER: &[u8] = b"an accepted value beyond the imported root in group one";

fn intervals(root: &Path) -> io::Result<PaxosKvConfig> {
    let mut cfg = config(root, "local-volume");
    cfg.node.wal_backend = cfg.wal_backend.clone();
    cfg.crowtree_store_kind = "block".into();
    cfg.node.kv_backend = "block".into();
    cfg.wal.wal_segment_size = 64 * 1024;
    for i in 1..=2 {
        let path = root.join(format!("disk{i}"));
        let size = 16 * 1024 * 1024;
        fs::File::create(&path)?.set_len(size)?;
        cfg.node.local_intervals.push(LocalIntervalConfig {
            path,
            start: 4096,
            end: size - 4096,
            alignment: 4096,
            block_bytes: 16384,
            uuid: [i; 16],
        });
    }
    format_empty_intervals(&cfg.node.local_intervals)?;
    Ok(cfg)
}

async fn seed(cfg: &PaxosKvConfig, peer: &str) -> (u64, Vec<u8>) {
    let registry = Arc::new(PaxosKvStoreRegistry::try_with_config(cfg.clone()).unwrap());
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.start().await.unwrap();
    registry.add_store(0, &store);
    let mgmt = Management::start(&registry).await;
    let join = json!({"replica_id":7,"peer_endpoint":peer});
    let (status, body) = mgmt
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let create = json!({"group_id":2,"replica_id":9,"initial_role":"leader","start_election":false});
    let (status, body) = mgmt
        .request(Method::POST, "/stores/0/groups", Some(&create))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let sibling = store.get_group(2).unwrap();
    let result = sibling
        .propose(
            encode_put_payload(b"key", b"sibling on the same disks"),
            None,
            None,
        )
        .await;
    assert!(matches!(result, ProposeResult::Chosen { .. }), "{result:?}");
    let witness = sibling.local_replica().learner.engine_get(b"key").await.unwrap();
    let report = crowdb_paxos_kv::kv::checkpoint_engine(sibling.local_replica().learner.engine_arc())
        .await
        .unwrap();
    assert!(report.durable_committed && report.durable_coverage >= witness.0);
    let a = store.get_group(1).unwrap();
    let wal = a.local_replica().wal().unwrap();
    let entry = PxLogEntry {
        slot: a.local_replica().contiguous_applied() + 1,
        ballot: PxBallot::new(3, 7),
        term: 3,
        payload: Bytes::from_static(MARKER).into(),
    };
    wal.append(&WALRecord::from_accepted(1, &entry)).await.unwrap();
    wal.seal_all().await.unwrap();
    drop((a, sibling));
    store.shutdown(Duration::from_secs(3)).await;
    witness
}

async fn reopen(cfg: &PaxosKvConfig) -> io::Result<Arc<PaxosKvStoreRegistry>> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match PaxosKvStoreRegistry::try_with_config(cfg.clone()) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => tokio::task::yield_now().await,
                result => break result.map(Arc::new),
            }
        }
    })
    .await?
}

fn locate_accepted(cfg: &PaxosKvConfig) -> io::Result<(fs::File, usize)> {
    // Locate the accepted payload only to target the physical fault. The
    // reader gets the same two logical pipelines for every replay.
    let mut locations = Vec::new();
    for disk in &cfg.node.local_intervals {
        let contents = fs::read(&disk.path)?;
        for (offset, bytes) in contents.windows(MARKER.len()).enumerate() {
            if bytes == MARKER {
                locations.push((disk.path.clone(), offset));
            }
        }
    }
    let [(path, offset)] = locations
        .try_into()
        .expect("one physical copy of the accepted entry");
    let disk = fs::OpenOptions::new().read(true).write(true).open(path)?;
    Ok((disk, offset))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_logical_journal_replays_after_io_returns_and_only_its_damaged_replica_is_replaced(
) -> Result<(), Box<dyn std::error::Error>> {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("two-volume-wal-replacement");
    let cfg = intervals(root.path())?;
    let source = source_member().await;
    let peer = source.listen_addr().unwrap().to_string();
    let expected = source
        .get_group(1)
        .unwrap()
        .local_replica()
        .learner
        .engine_get(b"key")
        .await
        .unwrap();
    let sibling = seed(&cfg, &peer).await;
    let registry = reopen(&cfg).await?;
    let IoBackend::LocalHost(host) = registry.wal_backend.as_ref() else {
        unreachable!()
    };

    let (disk, offset) = locate_accepted(&cfg)?;
    let (set, tree) = host.group(0, 1, 7, cfg.wal.wal_segment_size, false)?;
    let paths = set.pipeline_paths().to_vec();
    assert_eq!(paths.len(), 2);
    let backend = Arc::new(IoBackend::LocalVolumes(set));
    let size = usize::try_from(disk.metadata()?.len())?;
    let end = offset / 4096 * 4096;
    let mut tail = vec![0; size - end];
    disk.read_exact_at(&mut tail, end as u64)?;
    let scanned = scan_backend_groups(&registry).await?;
    assert_eq!(scanned.len(), 2);
    let selected = groups_to_restore(&registry, &scanned, false).await?;
    disk.set_len(end as u64)?;
    let error = replay_confirmed(&backend, &paths, 1, expected.0)
        .await
        .unwrap_err();
    assert!(journal_damage(&error).is_none(), "{error}");
    let startup_error = load_local_groups(&selected, &registry).await.unwrap_err();
    assert!(
        startup_error.contains("failed to load store 0 group 1"),
        "{startup_error}"
    );
    assert!(registry.damaged_group(0, 1).is_none());
    disk.write_all_at(&tail, end as u64)?;
    disk.sync_all()?;
    let replay = replay_confirmed(&backend, &paths, 1, expected.0).await?;
    assert!(replay
        .records
        .iter()
        .filter_map(WALRecord::to_log_entry)
        .any(|e| e.payload.to_bytes().as_ref() == MARKER));
    drop((backend, tree));
    load_local_groups(&selected, &registry).await?;
    let store = registry.get_store(0).unwrap();
    let original = store.get_group(1).unwrap();
    assert_eq!(original.local_replica().id, 7);
    assert_eq!(
        original.local_replica().learner.engine_get(b"key").await,
        Some(expected.clone())
    );
    drop(original);
    store.shutdown(Duration::from_secs(3)).await;
    drop((store, registry));

    disk.write_all_at(&[MARKER[0] ^ 1], offset as u64)?;
    disk.sync_all()?;
    let registry = reopen(&cfg).await?;
    let IoBackend::LocalHost(host) = registry.wal_backend.as_ref() else {
        unreachable!()
    };
    let scanned = scan_backend_groups(&registry).await?;
    assert_eq!(scanned.len(), 2);
    let selected = groups_to_restore(&registry, &scanned, false).await?;
    load_local_groups(&selected, &registry).await?;
    let damaged = registry.damaged_group(0, 1).expect("stable journal corruption");
    assert_eq!(damaged.replica_id, 7);
    assert!(damaged.reason.contains("invalid regions"), "{}", damaged.reason);
    let mgmt = Management::start(&registry).await;
    for (id, expected_status) in [(7, StatusCode::CONFLICT), (8, StatusCode::CREATED)] {
        let join = json!({"replica_id":id,"peer_endpoint":peer});
        let (status, body) = mgmt
            .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
            .await;
        assert_eq!(status, expected_status, "{body}");
    }
    assert!(host.archived(0, 1, 7)?);
    let store = registry.get_store(0).unwrap();
    for (gid, id, value) in [(1, 8, expected), (2, 9, sibling)] {
        let group = store.get_group(gid).unwrap();
        assert_eq!(group.local_replica().id, id);
        assert_eq!(
            group.local_replica().learner.engine_get(b"key").await,
            Some(value)
        );
    }
    assert!(!host.archived(0, 2, 9)?);
    store.shutdown(Duration::from_secs(3)).await;
    source.shutdown(Duration::from_secs(2)).await;
    Ok(())
}
