// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    config, encode_put_payload, store_wal_root, Management, NodeConfigStore, PaxosKvServer,
    PaxosKvStoreRegistry, ProposeResult, PxKvStore,
};
use crowdb_paxos_kv_server::recovery::restore::{groups_to_restore, scan_backend_groups};
use reqwest::{Method, StatusCode};
use serde_json::json;
use std::{fs, path::Path, process::Command, sync::Arc, time::Duration};

const ROOT: &str = "CROWDB_TEST_WIPE_ROOT";
const TEST: &str = "wipe_crash::a_wiped_voter_cannot_restart_after_its_journal_is_removed";

async fn voter(root: &Path, id: u64) -> (Arc<PxKvStore>, Management) {
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config(root, "file")));
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.start().await.unwrap();
    registry.add_store(0, &store);
    let mgmt = Management::start(&registry).await;
    let create = json!({"group_id":1,"replica_id":id,"initial_role":"follower","start_election":false});
    let (status, body) = mgmt
        .request(Method::POST, "/stores/0/groups", Some(&create))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    (store, mgmt)
}

async fn wipe(root: &Path) {
    let (store, mgmt) = voter(root, 7).await;
    let addresses = (store.listen_addr().unwrap().to_string(), &mgmt.origin);
    fs::write(
        root.join("endpoints.tmp"),
        serde_json::to_vec(&addresses).unwrap(),
    )
    .unwrap();
    fs::rename(root.join("endpoints.tmp"), root.join("endpoints")).unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        while !root.join("start-wipe").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    fs::write(root.join("pid"), std::process::id().to_string()).unwrap();
    let response = mgmt
        .request(Method::POST, "/stores/0/groups/1/wipe-user-data", None)
        .await;
    panic!("wipe returned before it was interrupted: {response:?}");
}

async fn put(survivors: [&Arc<PxKvStore>; 2], key: &[u8]) -> u64 {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            for store in survivors {
                let group = store.get_group(1).unwrap();
                if group.leader_read_ready() && group.local_replica().is_leader() {
                    if let ProposeResult::Chosen { slot } = group
                        .propose(encode_put_payload(key, b"confirmed"), None, None)
                        .await
                    {
                        return slot;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the healthy majority chooses a value")
}

async fn install(members: &[serde_json::Value], i: usize, origin: &str) {
    let peers: Vec<_> = members
        .iter()
        .enumerate()
        .filter(|(j, _)| *j != i)
        .map(|(_, member)| member)
        .collect();
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap()
        .post(format!("{origin}/stores/0/groups/1/remotes"))
        .json(&peers)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
}

fn trace_wipe(root: &Path, journal: &Path) -> tokio::process::Child {
    // Hold the syscall return after the kernel has removed the journal directory.
    // The HTTP handler cannot start recreating the group during this window.
    tokio::process::Command::new("strace")
        .args(["--kill-on-exit", "-f", "-o"])
        .arg(root.join("syscalls"))
        .args([
            "-e",
            "trace=rmdir,unlinkat",
            "-e",
            "inject=rmdir,unlinkat:delay_exit=1s",
            "-P",
        ])
        .arg(journal)
        .arg(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", TEST])
        .env(ROOT, root)
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Linux strace syscall fault injection"]
async fn a_wiped_voter_cannot_restart_after_its_journal_is_removed() {
    if let Some(root) = std::env::var_os(ROOT) {
        wipe(Path::new(&root)).await;
        return;
    }
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wipe-crash");
    let cfg = config(root.path(), "file");
    let journal = store_wal_root(&cfg.wal_root, 0).join("group1");
    let mut tracer = trace_wipe(root.path(), &journal);
    let (eight, mgmt8) = voter(&root.path().join("eight"), 8).await;
    let (nine, mgmt9) = voter(&root.path().join("nine"), 9).await;
    let (endpoint, origin): (String, String) = tokio::time::timeout(Duration::from_secs(10), async {
        while !root.path().join("endpoints").exists() {
            assert!(tracer.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        serde_json::from_slice(&fs::read(root.path().join("endpoints")).unwrap()).unwrap()
    })
    .await
    .unwrap();
    let members = [
        json!({"replica_id":7,"endpoint":endpoint,"voting":true}),
        json!({"replica_id":8,"endpoint":eight.listen_addr().unwrap().to_string(),"voting":true}),
        json!({"replica_id":9,"endpoint":nine.listen_addr().unwrap().to_string(),"voting":true}),
    ];
    install(&members, 1, &mgmt8.origin).await;
    install(&members, 2, &mgmt9.origin).await;
    let survivors = [&eight, &nine];
    let prior = put(survivors, b"before wipe").await;
    install(&members, 0, &origin).await;
    fs::write(root.path().join("start-wipe"), []).unwrap();
    let pid = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            assert!(
                tracer.try_wait().unwrap().is_none(),
                "wipe process ended before the journal was removed"
            );
            if let Ok(pid) = fs::read_to_string(root.path().join("pid")) {
                if !journal.exists() {
                    break pid;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("wipe removes the journal");
    assert!(Command::new("kill")
        .args(["-KILL", &pid])
        .status()
        .unwrap()
        .success());
    assert!(!tracer.wait().await.unwrap().success());

    let registry = PaxosKvStoreRegistry::with_config(cfg.clone());
    let entries = NodeConfigStore::new(&cfg.config_root).load().await.unwrap();
    let entry = entries.group(0, 1).unwrap();
    assert_eq!(entry.replica_id, 7);
    assert_eq!(entry.members.iter().filter(|member| member.voting).count(), 3);
    let scanned = scan_backend_groups(&registry).await.unwrap();
    let error = groups_to_restore(&registry, &scanned, false).await.unwrap_err();
    assert!(
        error.contains("store 0 group 1 replica 7") && error.contains(journal.to_str().unwrap()),
        "{error}"
    );
    assert!(registry.get_store(0).is_none() && !journal.exists());
    let later = put(survivors, b"after wipe").await;
    assert!(later > prior);
    for store in survivors {
        let group = store.get_group(1).unwrap();
        tokio::time::timeout(
            Duration::from_secs(8),
            group.local_replica().await_apply_fence(later),
        )
        .await
        .unwrap();
        for (key, slot) in [
            (b"before wipe".as_slice(), prior),
            (b"after wipe".as_slice(), later),
        ] {
            assert_eq!(
                group.local_replica().learner.engine_get(key).await,
                Some((slot, b"confirmed".to_vec()))
            );
        }
    }
    for store in survivors {
        store.shutdown(Duration::from_secs(3)).await;
    }
}
