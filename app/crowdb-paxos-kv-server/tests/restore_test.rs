// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Tests for restore mode: local-disk scan + restart rebuild.

#[cfg(target_os = "linux")]
#[path = "restore/cold_history.rs"]
mod cold_history;
#[cfg(target_os = "linux")]
#[path = "restore/proposal_identity.rs"]
mod proposal_identity;
#[cfg(target_os = "linux")]
#[path = "restore/recovery_cost.rs"]
mod recovery_cost;
#[cfg(target_os = "linux")]
#[path = "restore/voters.rs"]
mod voters;

use crowdb_paxos_kv_server::recovery::restore::{group0_exists, scan_local_groups};

// ── Unit tests: scan_local_groups / group0_exists ───────────────

#[tokio::test]
async fn scan_local_groups_multi_store() {
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore");
    let waldata = dir.path().join("waldata");
    // store0/group0, store1/group1, store1/group2
    tokio::fs::create_dir_all(waldata.join("store0").join("group0"))
        .await
        .unwrap();
    tokio::fs::create_dir_all(waldata.join("store1").join("group1"))
        .await
        .unwrap();
    tokio::fs::create_dir_all(waldata.join("store1").join("group2"))
        .await
        .unwrap();
    // stray file at waldata root + a non-matching dir
    tokio::fs::write(waldata.join("README"), b"ignore me")
        .await
        .unwrap();
    tokio::fs::create_dir_all(waldata.join("notastore"))
        .await
        .unwrap();
    // store3 with no groups
    tokio::fs::create_dir_all(waldata.join("store3")).await.unwrap();

    let groups = scan_local_groups(&waldata).await.unwrap();
    assert_eq!(
        groups,
        vec![
            crowdb_paxos_kv_server::recovery::restore::LocalGroup {
                store_id: 0,
                group_id: 0
            },
            crowdb_paxos_kv_server::recovery::restore::LocalGroup {
                store_id: 1,
                group_id: 1
            },
            crowdb_paxos_kv_server::recovery::restore::LocalGroup {
                store_id: 1,
                group_id: 2
            },
        ]
    );
}

#[tokio::test]
async fn scan_local_groups_missing_dir_is_empty() {
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore");
    let waldata = dir.path().join("waldata"); // not created
    let groups = scan_local_groups(&waldata).await.unwrap();
    assert!(groups.is_empty());
}

#[tokio::test]
async fn group0_exists_true_and_false() {
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore");
    let waldata = dir.path().join("waldata");
    assert!(!group0_exists(&waldata));
    tokio::fs::create_dir_all(waldata.join("store0").join("group0"))
        .await
        .unwrap();
    assert!(group0_exists(&waldata));
}

#[tokio::test]
async fn group0_exists_ignores_other_stores() {
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore");
    let waldata = dir.path().join("waldata");
    tokio::fs::create_dir_all(waldata.join("store1").join("group1"))
        .await
        .unwrap();
    assert!(!group0_exists(&waldata));
}

// ── The journal directories held against the node's group entries ──

mod local_groups {
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use crowdb_paxos_kv::cluster::group_config::{PxGroupConfig, PxGroupMember};
    use crowdb_paxos_kv::cluster::local_replica::PxLocalReplicaRole;
    use crowdb_paxos_kv::cluster::node_config::NodeConfigStore;
    use crowdb_paxos_kv::cluster::{PaxosKvServer, PxKvStore};
    use crowdb_paxos_kv::common::config::PaxosKvConfig;
    use crowdb_paxos_kv::kv::CrowdbTreeStoreKind;
    use crowdb_paxos_kv::wal::IoBackend;
    use crowdb_paxos_kv_server::mgmt::{self, operation_registry::AppState};
    use crowdb_paxos_kv_server::recovery::damaged::set_journal_aside;
    use crowdb_paxos_kv_server::recovery::restore::{
        groups_to_restore, load_local_groups, scan_local_groups, LocalGroup,
    };
    use crowdb_paxos_kv_server::recovery::startup::{
        create_group_with_wal, store_crowdb_tree_path, store_wal_root,
    };
    use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;
    use serde_json::json;

    fn node(root: &Path) -> PaxosKvConfig {
        PaxosKvConfig {
            wal_root: root.join("wal"),
            config_root: root.join("conf"),
            data_root: root.join("data"),
            crowtree_store_kind: "mem-block".into(),
            wal_backend: "file".into(),
            ..PaxosKvConfig::for_tests()
        }
    }

    fn journal(config: &PaxosKvConfig, store: u64, group: u64) -> PathBuf {
        store_wal_root(&config.wal_root, store).join(format!("group{group}"))
    }

    /// The group entry of replica 7, which names replica 8 as another
    /// member when `with_member` is set.
    async fn entry(config: &PaxosKvConfig, store: u64, group: u64, with_member: bool) {
        // Port 0: a restore binds the store to the port its members name,
        // and takes one from the system when they name none.
        let member = |replica_id| PxGroupMember {
            replica_id,
            endpoint: "127.0.0.1:0".into(),
            voting: true,
        };
        let mut members = vec![member(7)];
        if with_member {
            members.push(member(8));
        }
        let recorded = PxGroupConfig {
            group_id: group,
            members,
            ..PxGroupConfig::default()
        };
        NodeConfigStore::new(&config.config_root)
            .save_group(store, &recorded, 7)
            .await
            .unwrap();
    }

    /// Replica 7 of a group as a node hosts it: its entry, which names
    /// replica 8 as well, a Tree directory and a journal directory.
    async fn hosted(config: &PaxosKvConfig, store: u64, group: u64) {
        let created = create_group_with_wal(
            store,
            group,
            7,
            PxLocalReplicaRole::Follower,
            config,
            Arc::new(IoBackend::File),
            CrowdbTreeStoreKind::Mem,
        )
        .await
        .unwrap();
        drop(created);
        entry(config, store, group, true).await;
        let tree = store_crowdb_tree_path(&config.data_root, store, group);
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("page"), b"tree").unwrap();
        assert!(journal(config, store, group).is_dir());
    }

    async fn recorded(config: &PaxosKvConfig, store: u64, group: u64) -> bool {
        NodeConfigStore::new(&config.config_root)
            .load()
            .await
            .unwrap()
            .group(store, group)
            .is_some()
    }

    /// What a start makes of the node's disk: the groups it restores, or
    /// why it does not start.
    async fn start(config: &PaxosKvConfig, system_cleanup_pending: bool) -> Result<Vec<(u64, u64)>, String> {
        let registry = PaxosKvStoreRegistry::with_config(config.clone());
        let scanned = scan_local_groups(&config.wal_root).await.unwrap();
        let groups = groups_to_restore(&registry, &scanned, system_cleanup_pending).await?;
        Ok(groups
            .iter()
            .map(|group| (group.store_id, group.group_id))
            .collect())
    }

    #[tokio::test]
    async fn server_exits_with_the_missing_voters_identity_and_journal_path() {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-process");
        let config = node(root.path());
        entry(&config, 1, 3, true).await;
        let path = root.path().join("service.toml");
        let contents = format!(
            "[node]\nroot = {:?}\nwal_backend = 'file'\nkv_backend = 'mem-block'\n",
            root.path()
        );
        std::fs::write(&path, contents).unwrap();
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new(env!("CARGO_BIN_EXE_crowdb-paxos-kv-server"))
                .arg("--config")
                .arg(&path)
                .arg("--log")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("server should refuse to start")
        .unwrap();
        let log = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.status.code(), Some(1), "{log}");
        assert!(log.contains("store 1 group 3 replica 7"), "{log}");
        assert!(
            log.contains(&root.path().join("waldata/store1/group3").display().to_string()),
            "{log}"
        );
        assert!(recorded(&config, 1, 3).await);
    }

    /// An entry that names other members without its journal directory is a
    /// replica that lost what it promised and accepted: the node does not
    /// start and changes nothing. With the directory back it starts as the
    /// same replica.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_replica_whose_journal_is_missing_keeps_the_node_from_starting() {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-journal-missing");
        let config = node(root.path());
        hosted(&config, 1, 1).await;
        hosted(&config, 1, 2).await;
        let kept = root.path().join("unmounted");
        std::fs::rename(journal(&config, 1, 1), &kept).unwrap();

        let refused = start(&config, false).await.unwrap_err();
        assert!(refused.contains("store 1 group 1 replica 7"), "{refused}");
        assert!(
            refused.contains(&journal(&config, 1, 1).display().to_string()),
            "{refused}"
        );
        assert!(!refused.contains("group 2"), "{refused}");
        // Nothing was changed: the other group and both entries are there.
        assert!(journal(&config, 1, 2).is_dir());
        assert!(recorded(&config, 1, 1).await && recorded(&config, 1, 2).await);
        assert!(store_crowdb_tree_path(&config.data_root, 1, 1).is_dir());

        std::fs::rename(&kept, journal(&config, 1, 1)).unwrap();
        assert_eq!(start(&config, false).await.unwrap(), [(1, 1), (1, 2)]);
        let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
        let groups = [1, 2].map(|group_id| LocalGroup {
            store_id: 1,
            group_id,
        });
        load_local_groups(&groups, &registry).await.unwrap();
        let store = registry.get_store(1).unwrap();
        assert_eq!(store.get_group(1).unwrap().local_replica().id, 7);
        store.shutdown(Duration::from_secs(5)).await;
    }

    /// Three states that are no missing journal: a creation that wrote the
    /// entry and got no further, a journal that was set aside for the
    /// replica, and a store 0 whose cleanup is pending.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_creation_that_did_not_complete_and_a_journal_set_aside_do_not_stop_the_start() {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-not-missing");
        let config = node(root.path());
        hosted(&config, 1, 2).await;
        // Only the local replica is named: the creation did not get to its journal.
        entry(&config, 1, 3, false).await;
        // The journal of replica 7 was renamed and is kept.
        hosted(&config, 1, 4).await;
        let aside = set_journal_aside(&IoBackend::File, &config.wal_root, 1, 4, 7)
            .await
            .unwrap();
        assert!(aside.is_some_and(|path| path.is_dir()));
        assert_eq!(start(&config, false).await.unwrap(), [(1, 2)]);
        assert!(recorded(&config, 1, 3).await && recorded(&config, 1, 4).await);

        // Store 0 with an entry that names another member and no journal:
        // its cleanup deals with it, the comparison leaves it alone.
        entry(&config, 0, 0, true).await;
        assert_eq!(start(&config, true).await.unwrap(), [(1, 2)]);
        let refused = start(&config, false).await.unwrap_err();
        assert!(refused.contains("store 0 group 0 replica 7"), "{refused}");
    }

    /// A removal removes the group's entry before its directories. A
    /// journal directory without an entry is such a removal, interrupted:
    /// the start deletes the Tree and the journal and restores the rest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_journal_directory_without_a_group_entry_is_deleted() {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-leftover");
        let config = node(root.path());
        hosted(&config, 1, 1).await;
        hosted(&config, 1, 2).await;
        NodeConfigStore::new(&config.config_root)
            .remove_group(1, 1)
            .await
            .unwrap();

        assert_eq!(start(&config, false).await.unwrap(), [(1, 2)]);
        assert!(!journal(&config, 1, 1).exists());
        assert!(!store_crowdb_tree_path(&config.data_root, 1, 1).exists());
        assert!(journal(&config, 1, 2).is_dir());
        assert!(store_crowdb_tree_path(&config.data_root, 1, 2).is_dir());
        assert!(recorded(&config, 1, 2).await);
    }

    /// Without `node-config.json` the replica a journal belongs to is
    /// unknown: the node does not start, and the directories are neither
    /// restored under another identity nor deleted as leftovers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn journal_directories_without_node_config_keep_the_node_from_starting() {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-no-node-config");
        let config = node(root.path());
        // A node that never created a group starts.
        assert_eq!(start(&config, false).await.unwrap(), []);

        hosted(&config, 1, 1).await;
        std::fs::remove_file(config.config_root.join("node-config.json")).unwrap();
        let refused = start(&config, false).await.unwrap_err();
        assert!(refused.contains("node-config.json does not exist"), "{refused}");
        assert!(journal(&config, 1, 1).is_dir());
        assert!(store_crowdb_tree_path(&config.data_root, 1, 1).is_dir());
    }

    fn ownership(config: &PaxosKvConfig, group: u64) -> PathBuf {
        config.config_root.join(format!("group-creation-1-{group}.json"))
    }

    /// The node's retired ownership of a group of store 1, as `remove_group`
    /// leaves it before it removes anything else.
    fn retire(config: &PaxosKvConfig, group: u64, deployed: bool) {
        let deployment = deployed.then(|| {
            json!({"cluster_id": uuid::Uuid::new_v4().to_string(),
                "operation_id": uuid::Uuid::new_v4().to_string()})
        });
        let status = json!({"version": 1, "store_id": 1, "group_id": group, "replica_id": 7,
            "deployment": deployment, "retired": true});
        let path = ownership(config, group);
        std::fs::write(&path, serde_json::to_vec(&status).unwrap()).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    /// `remove_group` retires the node's ownership of the group first. A
    /// start that finds the ownership retired with the entry and the
    /// directories still there completes the removal. The ownership of a
    /// deployment stays, retired; one without a deployment goes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_removal_that_stopped_after_retiring_the_ownership_is_completed() {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-retired");
        let config = node(root.path());
        for group in [1, 2, 3] {
            hosted(&config, 1, group).await;
        }
        retire(&config, 1, true);
        retire(&config, 2, false);

        assert_eq!(start(&config, false).await.unwrap(), [(1, 3)]);
        for group in [1, 2] {
            assert!(!recorded(&config, 1, group).await);
            assert!(!journal(&config, 1, group).exists());
            assert!(!store_crowdb_tree_path(&config.data_root, 1, group).exists());
        }
        let kept: serde_json::Value =
            serde_json::from_slice(&std::fs::read(ownership(&config, 1)).unwrap()).unwrap();
        assert_eq!(kept["retired"], true);
        assert!(!ownership(&config, 2).exists());
        assert!(recorded(&config, 1, 3).await && journal(&config, 1, 3).is_dir());
    }

    /// The entry is removed before the directories: a removal whose
    /// journal cannot be deleted has already removed the entry, so what is
    /// left is a leftover the next start deletes, not a missing journal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_removal_that_cannot_delete_the_journal_has_removed_the_group_entry() {
        removal_order(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_store_removal_forgets_its_entry_before_removing_its_wal() {
        removal_order(true).await;
    }

    async fn removal_order(remove_store: bool) {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-removal-order");
        let config = PaxosKvConfig {
            wal_backend: "mem-block".into(),
            ..node(root.path())
        };
        let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
        let store = Arc::new(PxKvStore::new(1, "127.0.0.1:0".parse().unwrap()));
        store.start().await.unwrap();
        registry.add_store(1, &store);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let router = mgmt::router(AppState::new(Arc::clone(&registry)));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let http = reqwest::Client::builder().no_proxy().build().unwrap();

        let create = json!({"group_id":1,"replica_id":7,"initial_role":"leader","start_election":false});
        let created = http
            .post(format!("{origin}/stores/1/groups"))
            .json(&create)
            .send()
            .await
            .unwrap();
        assert!(created.status().is_success(), "{}", created.text().await.unwrap());
        assert!(recorded(&config, 1, 1).await);

        let IoBackend::MemBlock(device) = registry.wal_backend.as_ref() else {
            panic!("the registry keeps its journal in memory");
        };
        device.controller().inject_io_error(true);
        let removed = http
            .delete(if remove_store {
                format!("{origin}/stores/1")
            } else {
                format!("{origin}/stores/1/groups/1")
            })
            .send()
            .await
            .unwrap();
        let status = removed.status();
        let answer = removed.text().await.unwrap();
        assert_eq!(status, reqwest::StatusCode::INTERNAL_SERVER_ERROR, "{answer}");
        let failed = if remove_store {
            "failed to delete WAL store dir"
        } else {
            "failed to delete WAL dir"
        };
        assert!(answer.contains(failed), "{answer}");
        if remove_store {
            let node = NodeConfigStore::new(&config.config_root).load().await.unwrap();
            assert!(node.store(1).is_none());
        }
        assert!(
            !recorded(&config, 1, 1).await,
            "the entry outlived the failed removal"
        );

        device.controller().inject_io_error(false);
        server.abort();
        store.shutdown(Duration::from_secs(5)).await;
    }
}
