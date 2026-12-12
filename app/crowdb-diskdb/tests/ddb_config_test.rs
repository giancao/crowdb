// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Config validation + `load_from_file` tests.

use crowdb_common::config::BaseConfig;
use crowdb_diskdb::ddb_config::{validate, DdbConfig, LoadAwareWeight};

#[test]
fn config_validate_accepts_default() {
    let config = DdbConfig::default();
    validate(&config).expect("default config should be valid");
}

/// A registration must outlive one heartbeat that was not written: its TTL
/// exceeds the heartbeat interval plus the retry interval.
#[test]
fn config_validate_requires_a_ttl_beyond_one_missed_heartbeat() {
    let mut config = DdbConfig::default();
    assert_eq!(
        (
            config.heartbeat.interval_secs,
            config.heartbeat.retry_interval_secs,
            config.heartbeat.ttl_secs
        ),
        (10, 1, 20)
    );
    config.heartbeat.interval_secs = 2;
    config.heartbeat.ttl_secs = 10;
    validate(&config).expect("a two-second heartbeat with a ten-second TTL is valid");
    config.heartbeat.ttl_secs = 3;
    assert!(validate(&config).is_err());
    config.heartbeat.ttl_secs = 10;
    config.heartbeat.retry_interval_secs = 0;
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_non_power_of_two_block_size() {
    let mut config = DdbConfig::default();
    config.storage.block_size_bytes = 700 * 1024;
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_block_size_out_of_range() {
    let mut config = DdbConfig::default();
    config.storage.block_size_bytes = 256 * 1024;
    assert!(validate(&config).is_err());

    let mut config = DdbConfig::default();
    config.storage.block_size_bytes = 4 * 1024 * 1024;
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_zone_not_multiple_of_block() {
    let mut config = DdbConfig::default();
    config.storage.zone_size_bytes = 16 * 1024 * 1024 * 1024 + 1;
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_granularity_not_equal_to_block() {
    let mut config = DdbConfig::default();
    config.storage.allocate_granularity = 512 * 1024;
    config.storage.block_size_bytes = 1024 * 1024;
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_bad_rpc_listen_addr() {
    let mut config = DdbConfig::default();
    config.server.rpc_listen_addr = "not-an-addr".to_string();
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_zero_sync_interval() {
    let mut config = DdbConfig::default();
    config.sync.sync_interval_secs = 0;
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_zero_zone_rotate_count() {
    let mut config = DdbConfig::default();
    config.storage.zone_rotate_count = 0;
    assert!(validate(&config).is_err());
}

#[test]
fn config_validate_rejects_zero_cas_retry_limit() {
    let mut config = DdbConfig::default();
    config.storage.cas_retry_limit = 0;
    assert!(validate(&config).is_err());
}

#[test]
fn config_defaults_match_design() {
    let config = DdbConfig::default();
    assert_eq!(config.server.rpc_workers, 2);
    assert_eq!(config.server.kv_pool_size, 1);
    assert_eq!(config.server.kv_rpc_workers, 2);
    assert_eq!(config.storage.cas_retry_limit, 100);
    assert!(!config.persistence.free_batch_enabled);
    assert_eq!(config.persistence.free_flush_max_batch, 256);
    assert!(config.rebalance.enabled);
    assert_eq!(config.rebalance.plan_interval_secs, 300);
    assert_eq!(config.rebalance.imbalance_threshold_pct, 20);
    assert_eq!(config.rebalance.max_jobs_per_cycle, 1);
    assert_eq!(config.rebalance.zone_delay_secs, 3);
    assert_eq!(config.rebalance.hysteresis_secs, 600);
    assert_eq!(config.rebalance.min_target_free_bytes, 1 << 30);
    assert!(config.allocator.load_aware);
}

#[test]
fn rebalance_convergence_keys_parse_and_keep_their_defaults_when_absent() {
    let parse = |rebalance: &str| toml::from_str::<DdbConfig>(&format!("[server]\n[rebalance]\n{rebalance}"));
    let config = parse("hysteresis_secs = 0\nmin_target_free_bytes = 0\n").unwrap();
    assert_eq!(config.rebalance.hysteresis_secs, 0);
    assert_eq!(config.rebalance.min_target_free_bytes, 0);
    assert_eq!(config.rebalance.imbalance_threshold_pct, 20);
    assert!(validate(&config).is_ok());
    let partial = parse("imbalance_threshold_pct = 10\n").unwrap();
    assert_eq!(partial.rebalance.hysteresis_secs, 600);
    assert_eq!(partial.rebalance.min_target_free_bytes, 1 << 30);
    assert!(parse("min_target_free_bytes = -1\n").is_err());
    let example: DdbConfig = toml::from_str(include_str!("../conf/crowdb_diskdb_config.toml")).unwrap();
    assert_eq!(example.rebalance.hysteresis_secs, 600);
    assert_eq!(example.rebalance.min_target_free_bytes, 1 << 30);
}

#[test]
fn partial_persistence_config_keeps_defaults() {
    let config: DdbConfig = toml::from_str(
        r"
        [server]

        [persistence]
        free_batch_enabled = true
        free_flush_max_batch = 32
        ",
    )
    .unwrap();
    assert!(config.persistence.free_batch_enabled);
    assert_eq!(config.persistence.free_flush_max_batch, 32);
    assert_eq!(config.persistence.compaction_cadence_secs, 300);
    assert_eq!(config.persistence.snapshot_compaction_threshold, 4096);
}

#[test]
fn allocator_weight_policy_parses_and_keeps_other_defaults() {
    let config: DdbConfig = toml::from_str(
        r#"
        [server]

        [allocator]
        load_aware_weight = "inverse_used_pct"
        "#,
    )
    .unwrap();
    assert!(config.allocator.load_aware);
    assert!(matches!(
        config.allocator.load_aware_weight,
        LoadAwareWeight::InverseUsedPct
    ));
}

#[test]
fn config_rejects_zero_server_rpc_workers() {
    let mut config = DdbConfig::default();
    config.server.rpc_workers = 0;
    assert_eq!(
        validate(&config),
        Err("server.rpc_workers must be > 0".to_string())
    );
}

#[test]
fn config_rejects_zero_kv_transport_sizes() {
    let mut config = DdbConfig::default();
    config.server.kv_pool_size = 0;
    assert!(validate(&config).is_err());

    let mut config = DdbConfig::default();
    config.server.kv_rpc_workers = 0;
    assert!(validate(&config).is_err());
}

#[test]
fn config_rejects_zero_scanner_intervals() {
    let mut config = DdbConfig::default();
    config.scanner.scan_interval_secs = 0;
    assert_eq!(
        validate(&config),
        Err("scanner.scan_interval_secs must be > 0".to_string())
    );

    let mut config = DdbConfig::default();
    config.scanner.tentative_owner_scan_interval_secs = 0;
    assert_eq!(
        validate(&config),
        Err("scanner.tentative_owner_scan_interval_secs must be > 0".to_string())
    );
}

#[test]
fn config_rejects_invalid_rebalance_limits() {
    let mut config = DdbConfig::default();
    config.rebalance.plan_interval_secs = 0;
    assert_eq!(
        validate(&config),
        Err("rebalance.plan_interval_secs must be > 0".to_string())
    );

    let mut config = DdbConfig::default();
    config.rebalance.imbalance_threshold_pct = 101;
    assert_eq!(
        validate(&config),
        Err("rebalance.imbalance_threshold_pct must be <= 100".to_string())
    );

    let mut config = DdbConfig::default();
    config.rebalance.max_jobs_per_cycle = 0;
    assert_eq!(
        validate(&config),
        Err("rebalance.max_jobs_per_cycle must be > 0".to_string())
    );
}

#[test]
fn config_load_from_file_roundtrip() {
    let config = DdbConfig::default();
    let toml = toml::to_string_pretty(&config).expect("serialize");
    let tmp = crowdb_test_harness::test_dirs::test_data_dir().join("ddb_config_test.toml");
    std::fs::write(&tmp, &toml).expect("write temp");
    let loaded = crowdb_common::config::load_from_file::<DdbConfig>(&tmp).expect("load");
    assert_eq!(loaded.storage.block_size_bytes, config.storage.block_size_bytes);
    let _ = std::fs::remove_file(&tmp);
}

/// A minimal `[server]`-only config must parse and fill the remaining
/// sections from `Default` — this is the shape the console's
/// `resolve_diskdb_config_path` fallback generates. Guards against a
/// future required field on a sub-struct silently breaking that path.
#[test]
fn minimal_server_only_config_uses_section_defaults() {
    let toml = "[server]\n\
         http_listen_addr = \"0.0.0.0:11100\"\n\
         rpc_listen_addr = \"0.0.0.0:11200\"\n\
         kv_server_mgmt_seeds = [\"http://127.0.0.1:10000\"]\n";
    let config: DdbConfig = toml::from_str(toml).expect("minimal config parses");
    config.validate().expect("minimal config validates");
    // Defaults filled in for the omitted sections.
    assert_eq!(config.storage.block_size_bytes, 1024 * 1024);
    assert_eq!(config.heartbeat.interval_secs, 10);
    assert!(config.scanner.ghost.detect);
    assert_eq!(config.sync.sync_interval_secs, 10);
    assert_eq!(config.server.rpc_workers, 2);
}

#[test]
fn tracked_config_file_loads_and_validates() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("conf")
        .join("crowdb_diskdb_config.toml");
    let config = crowdb_common::config::load_from_file::<DdbConfig>(&path).expect("load tracked config");
    assert_eq!(config.server.rpc_workers, 2);
}

#[test]
fn partial_heartbeat_override_retains_other_liveness_defaults() {
    let config: DdbConfig = toml::from_str("[server]\nrpc_workers = 2\nlisten_addr = \"127.0.0.1:38123\"\nhttp_listen_addr = \"127.0.0.1:38124\"\nrpc_listen_addr = \"127.0.0.1:38125\"\nkv_server_mgmt_seeds = []\n[heartbeat]\ninterval_secs = 1\n").unwrap();
    assert_eq!(config.heartbeat.interval_secs, 1);
    assert_eq!(
        config.heartbeat.miss_threshold,
        DdbConfig::default().heartbeat.miss_threshold
    );
    assert_eq!(
        config.heartbeat.temp_failure_timeout_secs,
        DdbConfig::default().heartbeat.temp_failure_timeout_secs
    );
    validate(&config).unwrap();
}

#[test]
fn ownership_monitor_observes_fast_heartbeats_without_changing_failure_thresholds() {
    let mut config = crowdb_diskdb::ddb_config::DdbConfig::default();
    let ordinary = config.ownership_monitor_descriptor();
    assert_eq!(ordinary.heartbeat_interval_ms, 5_000);
    config.heartbeat.interval_secs = 1;
    let accelerated = config.ownership_monitor_descriptor();
    assert_eq!(accelerated.heartbeat_interval_ms, 1_000);
    assert_eq!(accelerated.suspect_after_ms, ordinary.suspect_after_ms);
    assert_eq!(accelerated.dead_after_ms, ordinary.dead_after_ms);
    assert_eq!(accelerated.lease_duration_ms, ordinary.lease_duration_ms);
}

/// The thresholds are set for a ten-second heartbeat: a live owner whose
/// heartbeat a Group 0 election delayed is not suspect, and the monitor reads
/// what the configuration says.
#[test]
fn ownership_thresholds_cover_a_delayed_heartbeat_and_reach_the_monitor() {
    let mut config = crowdb_diskdb::ddb_config::DdbConfig::default();
    assert_eq!(config.heartbeat.interval_secs, 10);
    assert_eq!(config.heartbeat.ownership_suspect_after_secs, 20);
    assert_eq!(config.heartbeat.ownership_dead_after_secs, 30);
    validate(&config).unwrap();
    let descriptor = config.ownership_monitor_descriptor();
    descriptor.validate().unwrap();
    assert_eq!(
        (
            descriptor.suspect_after_ms,
            descriptor.dead_after_ms,
            descriptor.lease_duration_ms
        ),
        (20_000, 30_000, 35_000)
    );

    config.heartbeat.interval_secs = 2;
    config.heartbeat.ownership_suspect_after_secs = 10;
    config.heartbeat.ownership_dead_after_secs = 15;
    validate(&config).unwrap();
    let descriptor = config.ownership_monitor_descriptor();
    descriptor.validate().unwrap();
    assert_eq!(
        (
            descriptor.suspect_after_ms,
            descriptor.dead_after_ms,
            descriptor.lease_duration_ms
        ),
        (10_000, 15_000, 20_000)
    );

    // One heartbeat that was not written is retried before the owner is suspect.
    config.heartbeat.ownership_suspect_after_secs = 3;
    assert!(validate(&config).is_err());
    config.heartbeat.ownership_suspect_after_secs = 4;
    validate(&config).unwrap();
    config.heartbeat.ownership_dead_after_secs = 3;
    assert!(validate(&config).is_err());
}

/// The configuration file is the only source of configuration: no argument
/// sets a value the file can set.
#[test]
fn command_line_sets_no_configuration_value() {
    for argument in [
        "--http-addr",
        "--rpc-listen-addr",
        "--http-port",
        "--rpc-port",
        "--rpc-workers",
        "--kv-connections",
        "--kv-client-rpc-workers",
        "--metrics-interval",
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_crowdb-diskdb"))
            .args(["--config", "/nonexistent/config.toml", argument, "1"])
            .output()
            .expect("the service binary runs");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.code() == Some(2) && stderr.contains("unexpected argument"),
            "{argument} is no longer an argument: {stderr}"
        );
    }
}

#[test]
fn metrics_interval_is_a_configuration_key() {
    assert_eq!(DdbConfig::default().metrics.interval_secs, 5);
    let config: DdbConfig =
        toml::from_str("[server]\n[metrics]\ninterval_secs = 1\n").expect("config parses");
    assert_eq!(config.metrics.interval_secs, 1);
}
