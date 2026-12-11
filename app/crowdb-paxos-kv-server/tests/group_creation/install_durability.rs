// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Interrupt the installing node while its real HTTP handler persists a promotion.

use super::{common, identity, restart, source_member, PaxosKvConfig, PaxosKvServer, TestGroupCreation};
use crowdb_paxos_kv::cluster::node_config::ConfigWritePoint;
use reqwest::{Client, Method, StatusCode};
use serde_json::json;
use std::{fs, path::Path, time::Duration};

const ROOT: &str = "CROWDB_TEST_INSTALL_ROOT";
const FAULT: &str = "CROWDB_TEST_INSTALL_FAULT";
const SOURCE: &str = "CROWDB_TEST_INSTALL_SOURCE";

fn configure(config: &mut PaxosKvConfig, root: &Path) {
    config.config_root = root.join("config");
    config.wal_root = root.join("wal");
    config.data_root = root.join("data");
    config.crowtree_store_kind = "block".into();
    config.wal_backend = "file".into();
}

async fn promote(origin: &str) -> reqwest::Result<reqwest::Response> {
    Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("{origin}/stores/0/groups/1/remotes"))
        .header("x-crowdb-membership-epoch", 3)
        .header("x-crowdb-membership-boundary-slot", 2)
        .json(&json!([{"replica_id":8,"endpoint":"127.0.0.1:8","voting":true}]))
        .send()
        .await
}

fn interrupt_write(config_path: &Path, at: ConfigWritePoint) {
    let dir = config_path.parent().unwrap();
    let root = dir.parent().unwrap();
    let fault = std::env::var(FAULT).unwrap();
    match (fault.as_str(), at) {
        ("open-error" | "sync-error", ConfigWritePoint::AfterRename) => {
            fs::rename(dir, root.join("saved-config")).unwrap();
            if fault == "sync-error" {
                // Opening this succeeds, but fsync on the device returns EINVAL.
                std::os::unix::fs::symlink("/dev/null", dir).unwrap();
            }
        }
        ("before-rename", ConfigWritePoint::BeforeRename)
        | ("after-rename" | "lost-rename", ConfigWritePoint::AfterRename)
        | ("after-sync", ConfigWritePoint::AfterDirectorySync) => {
            fs::write(root.join("at-cut"), []).unwrap();
            // The parent kills this process at the selected syscall boundary.
            loop {
                std::thread::park();
            }
        }
        _ => {}
    }
}

async fn install_in_child(root: &Path) {
    let fixture = TestGroupCreation::start_configured(false, |c| configure(c, root)).await;
    let source = std::env::var(SOURCE).unwrap();
    let join = json!({"replica_id":8,"peer_endpoint":source,"membership_boundary_slot":1});
    let (status, body) = fixture
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{}", String::from_utf8_lossy(&body));
    let members = json!([{"replica_id":1,"endpoint":source,"voting":true}]);
    let (status, body) = fixture
        .request(Method::POST, "/stores/0/groups/1/remotes", Some(&members))
        .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(identity(&fixture.store), (false, 2, 1));
    let dir = &fixture.registry.config.config_root;
    fs::copy(dir.join("node-config.json"), root.join("previous.json")).unwrap();
    fixture
        .store
        .get_group(1)
        .unwrap()
        .node_config_store()
        .unwrap()
        .observe_writes_for_tests(interrupt_write)
        .unwrap();
    let reply = promote(&fixture.origin).await.unwrap();
    let fault = std::env::var(FAULT).unwrap();
    assert!(
        matches!(fault.as_str(), "open-error" | "sync-error"),
        "unexpected install reply {reply:?}"
    );
    assert_eq!(reply.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(reply
        .text()
        .await
        .unwrap()
        .contains("failed to persist membership"));
    assert_eq!(identity(&fixture.store), (false, 2, 1));
    if fault == "sync-error" {
        fs::remove_file(dir).unwrap();
    }
    fs::rename(root.join("saved-config"), dir).unwrap();
    fs::write(root.join("at-cut"), []).unwrap();
    std::future::pending::<()>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_survives_directory_errors_and_installer_crashes() {
    if let Some(root) = std::env::var_os(ROOT) {
        install_in_child(Path::new(&root)).await;
        return;
    }
    let source = source_member().await;
    for fault in [
        "open-error",
        "sync-error",
        "before-rename",
        "after-rename",
        "lost-rename",
        "after-sync",
    ] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("membership-install");
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "install_durability::a_promotion_survives_directory_errors_and_installer_crashes",
            ])
            .env(ROOT, root.path())
            .env(FAULT, fault)
            .env(SOURCE, source.listen_addr().unwrap().to_string())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            while !root.path().join("at-cut").exists() {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "{fault}: installer exited before the cut"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("installer reaches the selected write boundary");
        child.kill().await.unwrap();

        let mut config = PaxosKvConfig::for_tests();
        configure(&mut config, root.path());
        if fault == "lost-rename" {
            // Model the other allowed disk image after power loss before directory sync.
            fs::rename(
                root.path().join("previous.json"),
                config.config_root.join("node-config.json"),
            )
            .unwrap();
        }
        let old = matches!(fault, "before-rename" | "lost-rename");
        let registry = restart(&config).await;
        let store = registry.get_store(0).unwrap();
        assert_eq!(
            identity(&store),
            if old { (false, 2, 1) } else { (true, 3, 2) },
            "{fault}"
        );
        let management = common::serve(&registry).await;
        assert_eq!(
            promote(&management.origin).await.unwrap().status(),
            StatusCode::OK,
            "{fault}"
        );
        assert_eq!(identity(&store), (true, 3, 2));
        let group = store.get_group(1).unwrap();
        assert_eq!(
            group.remote_replica_info(),
            [(1, source.listen_addr().unwrap().to_string().as_str(), true)]
        );
        assert_eq!(
            group.local_replica().learner.engine_get(b"key").await,
            Some((2, b"two".to_vec()))
        );
        store.shutdown(Duration::from_secs(5)).await;
        drop(management);
        drop(group);
        drop(store);
        drop(registry);
        let registry = restart(&config).await;
        let store = registry.get_store(0).unwrap();
        assert_eq!(
            identity(&store),
            (true, 3, 2),
            "{fault}: acknowledged install was lost"
        );
        store.shutdown(Duration::from_secs(5)).await;
    }
    source.shutdown(Duration::from_secs(5)).await;
}
