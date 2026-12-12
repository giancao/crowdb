// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! CLI argument parsing tests. Migrated from the inline `#[cfg(test)] mod
//! tests` in `crowdb-paxos-kv-server/src/cli.rs` per `.windsurf/workflows/coding.md`
//! §3 ("integration tests only — do not add new inline test modules").

use clap::Parser;
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv_server::cli::Cli;
use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;

fn load(name: &str, text: &str) -> Result<PaxosKvConfig, String> {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data(name);
    let path = root.path().join("server.toml");
    std::fs::write(&path, text).unwrap();
    PaxosKvConfig::load_from_file(&path)
}

#[test]
fn the_command_line_takes_the_configuration_file_and_the_log_arguments_and_nothing_else() {
    assert!(Cli::try_parse_from(["crowdb-paxos-kv-server"]).is_err());
    let cli = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--config",
        "/etc/crowdb/kv.toml",
        "--log-dir",
        "/var/log/crowdb",
        "--log",
        "--log-level",
        "debug",
        "--log-stderr",
        "warn",
        "--log-max-file-mb",
        "8",
        "--log-max-files",
        "2",
    ]);
    assert_eq!(cli.config, std::path::PathBuf::from("/etc/crowdb/kv.toml"));
    assert_eq!(cli.log_dir.as_deref(), Some("/var/log/crowdb"));
    assert!(cli.log);
    assert_eq!((cli.log_max_file_mb, cli.log_max_files), (8, 2));
    for argument in [
        ["--root", "/data/N-1"].as_slice(),
        &["--node-recovery-root", "/data"],
        &["--management-port", "10000"],
        &["--management-addr", "0.0.0.0"],
        &["--management-advertise-addr", "10.0.0.1"],
        &["--ports", "7001"],
        &["--stores", "0"],
        &["--groups", "1"],
        &["--replica", "1"],
        &["--kv-backend", "block"],
        &["--wal-backend", "block-device"],
        &["--no-fsync"],
        &["--instance-id", "1"],
        &["--node-id", "1"],
        &["--group0-management-seed", "http://10.0.0.1:10135"],
    ] {
        let mut arguments = vec!["crowdb-paxos-kv-server", "--config", "server.toml"];
        arguments.extend(argument);
        assert!(
            Cli::try_parse_from(arguments).is_err(),
            "{argument:?} is no longer an argument"
        );
    }
}

#[test]
fn identity_listeners_paths_and_backends_are_keys_of_the_node_table() {
    let config = load(
        "node-table-config",
        r#"
[node]
node_id = 7
instance_id = 9001
root = "/data/N-7"
recovery_root = "/data"
management_addr = "10.0.0.7"
management_port = 10000
management_advertise_addr = "10.0.0.7"
rpc_ports = [7001, 7002]
group0_management_seeds = ["http://10.0.0.1:10000"]
kv_backend = "mem-block"
wal_backend = "uring"
wal_skip_fsync = true
stores = [0, 1]
groups = [0, 3]
replica = 2
"#,
    )
    .unwrap();
    let node = &config.node;
    assert_eq!((node.node_id, node.instance_id), (Some(7), Some(9001)));
    assert_eq!(node.recovery_root.as_deref(), Some(std::path::Path::new("/data")));
    assert_eq!(
        (node.management_addr.as_str(), node.management_port),
        ("10.0.0.7", 10000)
    );
    assert_eq!(node.management_advertise_addr, Some("10.0.0.7".parse().unwrap()));
    assert_eq!(node.rpc_ports, [7001, 7002]);
    assert_eq!(node.group0_management_seeds, ["http://10.0.0.1:10000"]);
    assert_eq!(
        (&node.stores[..], &node.groups[..], node.replica),
        (&[0, 1][..], &[0, 3][..], 2)
    );
    // The fixed layout under the root and the backends the server runs on.
    assert_eq!(config.wal_root, std::path::Path::new("/data/N-7/waldata"));
    assert_eq!(config.config_root, std::path::Path::new("/data/N-7/conf"));
    assert_eq!(config.data_root, std::path::Path::new("/data/N-7/ctdata"));
    assert_eq!(config.log_dir, "/data/N-7/log");
    assert_eq!(
        config.node_root.as_deref(),
        Some(std::path::Path::new("/data/N-7"))
    );
    assert_eq!(config.crowtree_store_kind, "mem-block");
    assert_eq!(config.wal_backend, "uring");
    assert!(config.wal_skip_fsync);
}

#[test]
fn a_file_without_a_node_table_uses_durable_block_defaults() {
    let loaded = load("block-default-config", "").unwrap();
    assert_eq!(
        loaded.node,
        crowdb_paxos_kv::common::config::NodeConfig::default()
    );
    assert_eq!(loaded.node.management_addr, "0.0.0.0");
    assert_eq!(
        loaded.node.management_port,
        crowdb_protocol::PAXOS_KV_SERVER_MGMT_BASE
    );
    assert_eq!(loaded.node.replica, 1);
    assert_eq!(loaded.crowtree_store_kind, "block");
    assert_eq!(loaded.wal_backend, "block-device");
    assert!(!loaded.wal_skip_fsync);
    let defaults = PaxosKvConfig::default();
    assert_eq!(defaults.crowtree_store_kind, loaded.crowtree_store_kind);
    assert_eq!(defaults.wal_backend, loaded.wal_backend);
}

#[test]
fn node_values_outside_their_range_are_refused() {
    for (text, message) in [
        ("[node]\nmanagement_port = 0\n", "node.management_port"),
        ("[node]\nwal_backend = \"automatic\"\n", "node.wal_backend"),
        ("[node]\nkv_backend = \"file\"\n", "node.kv_backend"),
        ("[node]\nrpc_ports = [7001, 0]\n", "node.rpc_ports"),
        ("[node]\nreplica = 0\n", "node.replica"),
        ("[node]\nreplica = 129\n", "node.replica"),
        ("[node]\nstores = [0, 1]\nrpc_ports = [7001]\n", "node.rpc_ports"),
    ] {
        let error = load("node-range-config", text).unwrap_err();
        assert!(error.contains(message), "{text:?}: {error}");
    }
    for backend in ["block-device", "file", "uring", "mem-block"] {
        let config = load(
            "node-wal-backend-config",
            &format!("[node]\nwal_backend = \"{backend}\"\n"),
        )
        .unwrap();
        assert_eq!(config.wal_backend, backend);
    }
}

#[test]
fn registration_and_monitor_timing_is_set_in_the_configuration_file_and_by_no_argument() {
    let timing = |config: &PaxosKvConfig| {
        (
            config.server.keepalive_interval_secs,
            config.server.keepalive_retry_interval_secs,
            config.server.keepalive_ttl_secs,
            config.server.binding_monitor_interval_secs,
        )
    };
    assert_eq!(timing(&PaxosKvConfig::default()), (10, 1, 20, 1));
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("registration-timing-config");
    let path = root.path().join("server.toml");
    std::fs::write(
        &path,
        "[server]\nkeepalive_interval_secs = 2\nkeepalive_ttl_secs = 10\n",
    )
    .unwrap();
    assert_eq!(
        timing(&PaxosKvConfig::load_from_file(&path).unwrap()),
        (2, 1, 10, 1)
    );
    for argument in [
        "--keepalive-interval",
        "--keepalive-retry-interval",
        "--keepalive-ttl",
        "--binding-monitor-interval",
    ] {
        assert!(
            Cli::try_parse_from(["crowdb-paxos-kv-server", "--config", "server.toml", argument, "1"])
                .is_err(),
            "{argument} is no longer an argument"
        );
    }
}

#[test]
fn membership_intervals_are_positive_and_configurable_per_server() {
    let directory = crowdb_test_harness::test_dirs::tempdir_in_test_data("membership-intervals");
    let path = directory.path().join("kv.toml");
    let defaults = PaxosKvConfig::default().server;
    assert_eq!(defaults.membership_scan_interval_ms, 250);
    assert_eq!(defaults.membership_cleanup_interval_ms, 30_000);
    for (scan, cleanup) in [(1_000, 3_000), (0, 3_000), (1_000, 0)] {
        std::fs::write(&path, format!("[server]\nmembership_scan_interval_ms = {scan}\nmembership_cleanup_interval_ms = {cleanup}\n")).unwrap();
        let result = PaxosKvConfig::load_from_file(&path);
        if scan == 0 || cleanup == 0 {
            assert!(result.unwrap_err().contains("membership"));
        } else {
            let settings = result.unwrap().server;
            assert_eq!(settings.membership_scan_interval_ms, scan);
            assert_eq!(settings.membership_cleanup_interval_ms, cleanup);
        }
    }
}

#[test]
fn a_misspelled_configuration_key_is_reported_and_the_server_runs_on_its_other_settings() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("misspelled-config-key");
    let path = root.path().join("server.toml");
    std::fs::write(
        &path,
        "[server]\nkeepalive_interval_sec = 2\nkeepalive_ttl_secs = 12\n",
    )
    .unwrap();
    let (config, unknown) = crowdb_common::config::load_with_unknown_keys::<PaxosKvConfig>(&path).unwrap();
    assert_eq!(unknown, ["server.keepalive_interval_sec"]);
    assert_eq!(config.server.keepalive_interval_secs, 10);
    assert_eq!(config.server.keepalive_ttl_secs, 12);
    assert_eq!(
        PaxosKvConfig::load_from_file(&path).unwrap().server,
        config.server
    );
}

#[test]
fn explicit_uring_initialization_never_silently_falls_back() {
    let mut config = PaxosKvConfig::for_tests();
    config.wal_backend = "uring".to_owned();
    match PaxosKvStoreRegistry::try_with_config(config) {
        Ok(registry) => assert_eq!(format!("{:?}", registry.wal_backend), "Uring"),
        Err(error) => assert!(
            error.to_string().contains("requested WAL backend 'uring'"),
            "unexpected startup error: {error}"
        ),
    }
}

#[test]
fn transport_and_proposal_tunables_are_set_in_the_configuration_file_and_by_no_argument() {
    for argument in [
        ["--rpc-workers", "7"].as_slice(),
        &["--max-inflight", "23"],
        &["--coalesce-max-keys", "16"],
        &["--peer-pool-size", "3"],
        &["--send-queue-capacity", "2048"],
        &["--election-profile", "e2e"],
        &["--enable-nagle"],
        &["--quickack"],
        &["--event-write"],
        &["--metrics-interval", "1"],
    ] {
        let mut arguments = vec!["crowdb-paxos-kv-server", "--config", "server.toml"];
        arguments.extend(argument);
        assert!(
            Cli::try_parse_from(arguments).is_err(),
            "{argument:?} is no longer an argument"
        );
    }
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("tunables-config");
    let path = root.path().join("server.toml");
    std::fs::write(
        &path,
        "election_profile = \"e2e\"\n[paxos]\nmax_inflight_proposals = 23\ncoalesce_max_keys = 16\n[server]\nrpc_workers = 4\npeer_pool_size = 3\nsend_queue_capacity = 2048\nenable_nagle = true\nquickack = true\nevent_write = true\n[metrics]\ninterval_secs = 1\n",
    )
    .unwrap();
    let (config, unknown) = crowdb_common::config::load_with_unknown_keys::<PaxosKvConfig>(&path).unwrap();
    assert!(unknown.is_empty(), "{unknown:?}");
    assert_eq!(config.paxos.max_inflight_proposals, 23);
    assert_eq!(config.paxos.coalesce_max_keys, 16);
    assert_eq!(config.server.rpc_workers, 4);
    assert_eq!(config.server.peer_pool_size, 3);
    assert_eq!(config.server.send_queue_capacity, 2048);
    assert!(config.server.enable_nagle && config.server.quickack && config.server.event_write);
    assert_eq!(config.metrics.interval_secs, 1);
    assert_eq!(PaxosKvConfig::default().metrics.interval_secs, 5);
    assert_eq!(
        config.election,
        crowdb_paxos_kv::common::config::PxElectionConfig::for_e2e()
    );

    std::fs::write(&path, "election_profile = \"fastest\"\n").unwrap();
    assert!(PaxosKvConfig::load_from_file(&path).is_err());
    std::fs::write(&path, "[server]\nrpc_workers = 0\n").unwrap();
    assert!(PaxosKvConfig::load_from_file(&path).is_err());
}

#[test]
fn service_registry_rejects_file_tree_backend() {
    let config = PaxosKvConfig {
        crowtree_store_kind: "file".to_owned(),
        ..PaxosKvConfig::default()
    };
    let Err(error) = PaxosKvStoreRegistry::try_with_config(config) else {
        panic!("service registry accepted the file Tree backend");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("expected block or mem-block"));
}

#[test]
fn membership_step_down_wait_must_cover_the_selected_election_profile() {
    for (profile, wait, accepted) in [
        ("e2e", 1400, false),
        ("e2e", 1401, true),
        ("default", 5000, false),
        ("default", 5001, true),
    ] {
        let settings = format!(
            "election_profile = \"{profile}\"\n[server]\nmembership_step_down_election_ms = {wait}\n"
        );
        assert_eq!(load("membership-step-down", &settings).is_ok(), accepted);
    }
}
