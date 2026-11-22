// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! CLI argument parsing tests. Migrated from the inline `#[cfg(test)] mod
//! tests` in `crowdb-paxos-kv-server/src/cli.rs` per `.windsurf/workflows/coding.md`
//! §3 ("integration tests only — do not add new inline test modules").

use clap::Parser;
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv_server::cli::{parse_id_list, parse_port_list, Cli};
use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;

#[test]
fn parse_single() {
    assert_eq!(parse_id_list("42").unwrap(), vec![42]);
}

#[test]
fn parse_multiple() {
    assert_eq!(parse_id_list("1,2,3").unwrap(), vec![1, 2, 3]);
}

#[test]
fn parse_range() {
    assert_eq!(parse_id_list("10..13").unwrap(), vec![10, 11, 12, 13]);
}

#[test]
fn parse_mixed() {
    assert_eq!(parse_id_list("5,10..13,20").unwrap(), vec![5, 10, 11, 12, 13, 20]);
}

#[test]
fn parse_dedup() {
    assert_eq!(parse_id_list("1,1,2,2..4").unwrap(), vec![1, 2, 3, 4]);
}

#[test]
fn parse_empty_error() {
    assert!(parse_id_list("").is_err());
}

#[test]
fn parse_bad_range() {
    assert!(parse_id_list("10..5").is_err());
}

#[test]
fn parse_port_out_of_range() {
    assert!(parse_port_list("70000").is_err());
}

#[test]
fn parse_port_valid() {
    assert_eq!(parse_port_list("8080,9090").unwrap(), vec![8080, 9090]);
}

#[test]
fn parse_port_rejects_zero() {
    assert!(parse_port_list("0").is_err());
    assert!(parse_port_list("10000,0").is_err());
    assert!(parse_port_list("0..5").is_err());
}

#[test]
fn parse_root_cli_option() {
    let cli = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        "/data/N-1",
        "--management-port",
        "10000",
    ]);
    assert_eq!(cli.root, std::path::PathBuf::from("/data/N-1"));
    // --config is now optional.
    assert!(cli.config.is_none());
    assert_eq!(cli.kv_backend, "block");
    assert_eq!(cli.wal_backend, "block-device");
    assert!(!cli.no_fsync);
    let defaults = PaxosKvConfig::default();
    assert_eq!(defaults.crowtree_store_kind, cli.kv_backend);
    assert_eq!(defaults.wal_backend, cli.wal_backend);
    assert!(!defaults.wal_skip_fsync);
}

#[test]
fn parse_root_is_required() {
    // Omitting --root should fail (clap rejects the invocation).
    let result = Cli::try_parse_from(["crowdb-paxos-kv-server", "--management-port", "10000"]);
    assert!(result.is_err());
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
            Cli::try_parse_from(["crowdb-paxos-kv-server", "--root", "/data/N-1", argument, "1"]).is_err(),
            "{argument} is no longer an argument"
        );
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
fn loaded_configuration_uses_durable_block_defaults() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("block-default-config");
    let path = root.path().join("server.toml");
    std::fs::write(&path, "").unwrap();
    let loaded = PaxosKvConfig::load_from_file(&path).unwrap();
    assert_eq!(loaded.crowtree_store_kind, "block");
    assert_eq!(loaded.wal_backend, "block-device");
    assert!(!loaded.wal_skip_fsync);
}

#[test]
fn management_port_rejects_zero() {
    let result = Cli::try_parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--management-port",
        "0",
    ]);
    assert!(result.is_err());
}

#[test]
fn wal_backend_accepts_explicit_uring() {
    let cli = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--wal-backend",
        "uring",
    ]);
    assert_eq!(cli.wal_backend, "uring");
    let invalid = Cli::try_parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--wal-backend",
        "automatic",
    ]);
    assert!(invalid.is_err());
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
fn rpc_workers_is_only_an_explicit_override() {
    let defaults = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
    ]);
    assert_eq!(defaults.rpc_workers, None);
    assert_eq!(defaults.election_profile, None);
    assert_eq!(defaults.max_inflight, None);
    assert_eq!(defaults.peer_pool_size, None);
    assert_eq!(defaults.send_queue_capacity, None);

    let overridden = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--rpc-workers",
        "7",
    ]);
    assert_eq!(overridden.rpc_workers, Some(7));

    let invalid = Cli::try_parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--rpc-workers",
        "0",
    ]);
    assert!(invalid.is_err());
}

#[test]
fn service_tree_backend_accepts_block_and_mem_block() {
    let defaults = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
    ]);
    assert_eq!(defaults.kv_backend, "block");
    assert_eq!(PaxosKvConfig::default().crowtree_store_kind, "block");

    let memory = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--kv-backend",
        "mem-block",
    ]);
    assert_eq!(memory.kv_backend, "mem-block");
    let error = Cli::try_parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--kv-backend",
        "file",
    ])
    .unwrap_err();
    assert_eq!(error.kind(), clap::error::ErrorKind::InvalidValue);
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
fn config_values_survive_absent_cli_and_explicit_values_override() {
    let defaults = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
    ]);
    let mut config = PaxosKvConfig::default();
    config.paxos.max_inflight_proposals = 19;
    config.server.peer_pool_size = 7;
    config.server.send_queue_capacity = 1234;
    config.server.rpc_workers = 5;
    config.server.enable_nagle = true;
    config.server.quickack = true;
    config.server.event_write = true;
    defaults.apply_config_overrides(&mut config).unwrap();
    assert_eq!(config.paxos.max_inflight_proposals, 19);
    assert_eq!(config.server.peer_pool_size, 7);
    assert_eq!(config.server.send_queue_capacity, 1234);
    assert_eq!(config.server.rpc_workers, 5);
    assert!(config.server.enable_nagle);
    assert!(config.server.quickack);
    assert!(config.server.event_write);

    let overrides = Cli::parse_from([
        "crowdb-paxos-kv-server",
        "--root",
        ".crowdb-runtime/ephemeral/cli-parse/n1",
        "--max-inflight",
        "23",
        "--peer-pool-size",
        "3",
        "--send-queue-capacity",
        "2048",
        "--rpc-workers",
        "4",
    ]);
    overrides.apply_config_overrides(&mut config).unwrap();
    assert_eq!(config.paxos.max_inflight_proposals, 23);
    assert_eq!(config.server.peer_pool_size, 3);
    assert_eq!(config.server.send_queue_capacity, 2048);
    assert_eq!(config.server.rpc_workers, 4);
}
