// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    config, encode_put_payload, flip, journal, segment, set_aside, source_member, store_wal_root, Management,
    PaxosKvConfig, PaxosKvServer, PaxosKvStoreRegistry, ProposeResult, PxKvStore,
};
use crowdb_paxos_kv::wal::IoBackend;
use crowdb_paxos_kv_server::recovery::damaged::set_journal_aside;
use crowdb_paxos_kv_server::recovery::restore::{groups_to_restore, load_local_groups, scan_backend_groups};
use reqwest::{Method, StatusCode};
use serde_json::json;
use std::{fs, path::Path, process::Command, sync::Arc, time::Duration};

const TEST: &str = "archive_crash::archive_interruption_preserves_both_groups";
const ROOT: &str = "CROWDB_TEST_ARCHIVE_ROOT";
const FAULT: &str = "CROWDB_TEST_ARCHIVE_FAULT";

async fn choose(group: &super::PxGroup, value: &[u8]) -> (u64, Vec<u8>) {
    let result = group.propose(encode_put_payload(b"key", value), None, None).await;
    assert!(matches!(result, ProposeResult::Chosen { .. }), "{result:?}");
    group.local_replica().learner.engine_get(b"key").await.unwrap()
}

async fn prepare(config: &PaxosKvConfig) -> (u64, Vec<u8>) {
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.start().await.unwrap();
    registry.add_store(0, &store);
    let mgmt = Management::start(&registry).await;
    let create = json!({"group_id":2,"replica_id":9,"initial_role":"leader","start_election":false});
    let (status, body) = mgmt
        .request(Method::POST, "/stores/0/groups", Some(&create))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let group = store.get_group(2).unwrap();
    let sibling = choose(&group, b"sibling").await;
    let report = crowdb_paxos_kv::kv::checkpoint_engine(group.local_replica().learner.engine_arc())
        .await
        .unwrap();
    assert!(report.durable_committed && report.durable_coverage >= sibling.0);
    drop(group);
    store.shutdown(Duration::from_secs(2)).await;
    journal(&registry.wal_backend, config, 1).await;
    flip(&segment(config, 1, 1), 40);
    sibling
}

async fn interrupt(root: &Path) {
    let cfg = config(root, "file");
    let archive = || set_journal_aside(&IoBackend::File, &cfg.wal_root, 0, 1, 7);
    if std::env::var(FAULT).unwrap() == "after-sync" {
        assert!(archive().await.unwrap().is_some());
    } else {
        // strace makes every fsync on this store directory fail. The second
        // attempt must report the failure even though the rename is visible.
        assert_eq!(archive().await.unwrap_err().raw_os_error(), Some(5));
        assert_eq!(set_aside(&cfg).len(), 1);
        assert_eq!(archive().await.unwrap_err().raw_os_error(), Some(5));
    }
    fs::write(root.join("cut"), []).unwrap();
    let result = Command::new("kill")
        .args(["-KILL", &std::process::id().to_string()])
        .status();
    panic!("installer survived SIGKILL: {result:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Linux strace syscall fault injection"]
async fn archive_interruption_preserves_both_groups() {
    if let Some(root) = std::env::var_os(ROOT) {
        interrupt(Path::new(&root)).await;
        return;
    }
    let source = source_member().await;
    for fault in ["before-sync", "lost-rename", "after-sync"] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("archive-crash");
        let cfg = PaxosKvConfig {
            crowtree_store_kind: "block".into(),
            ..config(root.path(), "file")
        };
        let sibling = prepare(&cfg).await;
        let old_segment = segment(&cfg, 1, 1);
        let damaged = fs::read(&old_segment).unwrap();
        let mut child = Command::new("strace");
        child
            .args(["-f", "-o"])
            .arg(root.path().join("syscalls"))
            .args(["-e", "trace=fsync", "-P"])
            .arg(store_wal_root(&cfg.wal_root, 0));
        if fault != "after-sync" {
            child.args(["-e", "inject=fsync:error=EIO"]);
        }
        let status = child
            .arg(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", TEST])
            .env(ROOT, root.path())
            .env(FAULT, fault)
            .status()
            .unwrap();
        assert!(
            !status.success() && root.path().join("cut").exists(),
            "{fault}: {status}"
        );
        let [archived] = set_aside(&cfg).try_into().expect("one original journal");
        if fault == "lost-rename" {
            fs::rename(archived, old_segment.parent().unwrap()).unwrap();
        }
        let registry = Arc::new(PaxosKvStoreRegistry::with_config(cfg.clone()));
        let groups = scan_backend_groups(&registry).await.unwrap();
        let selected = groups_to_restore(&registry, &groups, false).await.unwrap();
        load_local_groups(&selected, &registry).await.unwrap();
        let store = registry.get_store(0).unwrap();
        assert!(store.get_group(1).is_none());
        assert_eq!(registry.damaged_group(0, 1).is_some(), fault == "lost-rename");
        let mgmt = Management::start(&registry).await;
        let join = |rid| json!({"replica_id":rid, "peer_endpoint":source.listen_addr().unwrap().to_string()});
        let (old, body) = mgmt
            .request(Method::POST, "/stores/0/groups/1/join", Some(&join(7)))
            .await;
        assert_eq!(old, StatusCode::CONFLICT, "{body}");
        let expected = choose(&source.get_group(1).unwrap(), fault.as_bytes()).await;
        let (new, body) = mgmt
            .request(Method::POST, "/stores/0/groups/1/join", Some(&join(8)))
            .await;
        assert_eq!(new, StatusCode::CREATED, "{body}");
        let replacement = store.get_group(1).unwrap();
        assert_eq!(replacement.local_replica().id, 8);
        assert_eq!(
            replacement.local_replica().learner.engine_get(b"key").await,
            Some(expected)
        );
        assert_eq!(
            store
                .get_group(2)
                .unwrap()
                .local_replica()
                .learner
                .engine_get(b"key")
                .await,
            Some(sibling)
        );
        let [aside] = set_aside(&cfg)
            .try_into()
            .expect("the original journal is retained once");
        assert_eq!(fs::read(aside.join("seg-0000001.ck")).unwrap(), damaged);
        drop(replacement);
        store.shutdown(Duration::from_secs(3)).await;
    }
    source.shutdown(Duration::from_secs(2)).await;
}
