// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_chunkdb::chunkdb_config::{ChunkdbConfig, DeploymentMode, PlacementMode};
use crowdb_chunkdb::selector::FailureDomainPriority;
use crowdb_common::config::BaseConfig;

#[test]
fn rpc_workers_defaults_and_validates() {
    let config: ChunkdbConfig = toml::from_str("[server]\n").expect("partial config parses");
    assert_eq!(config.server.rpc_workers, 2);
    assert_eq!(config.conversion_io.rpc_workers, 2);
    config.validate().expect("default workers validate");

    let mut invalid = config;
    invalid.server.rpc_workers = 0;
    assert_eq!(
        invalid.validate(),
        Err("server.rpc_workers must be > 0".to_string())
    );
}

/// An override names the keys it changes: every table keeps the defaults of
/// the keys it leaves out.
#[test]
fn a_table_that_names_one_key_keeps_the_other_defaults() {
    let defaults = ChunkdbConfig::default();
    let config: ChunkdbConfig = toml::from_str(
        "[maintenance_scan]\ninterval_secs = 5\n\
         [repair]\nmax_concurrency = 8\n\
         [placement_repair]\nmax_concurrency = 4\n\
         [placement_rebalance]\nscan_interval_secs = 3\n\
         [reservation]\nscan_interval_secs = 4\n\
         [lifecycle]\nsweep_chunk_lock_interval_secs = 5\n\
         [topology]\n[metrics]\n",
    )
    .expect("tables that name one key parse");
    assert_eq!(config.maintenance_scan.interval_secs, 5);
    assert_eq!(
        config.maintenance_scan.batch_size,
        defaults.maintenance_scan.batch_size
    );
    assert_eq!(defaults.maintenance_scan.interval_secs, 20);
    assert_eq!(defaults.maintenance_scan.batch_size, 256);
    assert_eq!(config.repair.max_concurrency, 8);
    assert_eq!(config.repair.enabled, defaults.repair.enabled);
    assert_eq!(config.placement_repair.max_concurrency, 4);
    assert_eq!(config.placement_repair.enabled, defaults.placement_repair.enabled);
    assert_eq!(config.placement_rebalance.scan_interval_secs, 3);
    assert_eq!(
        config.placement_rebalance.imbalance_threshold_pct,
        defaults.placement_rebalance.imbalance_threshold_pct
    );
    assert_eq!(config.reservation.scan_interval_secs, 4);
    assert_eq!(config.reservation.max_bytes, defaults.reservation.max_bytes);
    assert_eq!(config.lifecycle.sweep_chunk_lock_interval_secs, 5);
    assert_eq!(config.lifecycle.cache_capacity, defaults.lifecycle.cache_capacity);
    assert_eq!(
        config.topology.refresh_interval_secs,
        defaults.topology.refresh_interval_secs
    );
    assert_eq!(config.metrics, defaults.metrics);
}

/// A registration must outlive one heartbeat that was not written: its TTL
/// exceeds the keep-alive interval plus the retry interval.
#[test]
fn keepalive_ttl_must_exceed_one_missed_heartbeat() {
    let mut config = ChunkdbConfig::default();
    assert_eq!(
        (
            config.server.keepalive_interval_secs,
            config.server.keepalive_retry_interval_secs,
            config.server.keepalive_ttl_secs
        ),
        (10, 1, 20)
    );
    config.server.keepalive_interval_secs = 2;
    config.server.keepalive_ttl_secs = 10;
    config
        .validate()
        .expect("a two-second keep-alive with a ten-second TTL is valid");
    config.server.keepalive_ttl_secs = 3;
    assert!(config.validate().is_err());
    config.server.keepalive_ttl_secs = 10;
    config.server.keepalive_retry_interval_secs = 0;
    assert!(config.validate().is_err());
    // A disabled keep-alive writes no registration and has no TTL to check.
    config.server.keepalive_interval_secs = 0;
    config.validate().expect("a disabled keep-alive needs no TTL");
}

/// The domain monitor ticks on its own key, apart from the keep-alive
/// interval, and no slower than its suspect threshold.
#[test]
fn ownership_monitor_tick_is_bounded_by_the_suspect_threshold() {
    let mut config = ChunkdbConfig::default();
    assert_eq!(config.server.ownership_monitor_tick_ms, 1_000);
    config.server.keepalive_interval_secs = 10;
    config
        .validate()
        .expect("the tick does not follow the keep-alive interval");
    assert_eq!(config.server.ownership_monitor_tick_ms, 1_000);
    for tick in [0, 20_001] {
        config.server.ownership_monitor_tick_ms = tick;
        assert!(config.validate().is_err(), "{tick}");
    }
    config.server.ownership_monitor_tick_ms = 20_000;
    config.validate().unwrap();
    config.server.keepalive_interval_secs = 1;
    config.server.ownership_suspect_after_secs = 10;
    config.server.ownership_dead_after_secs = 15;
    assert!(
        config.validate().is_err(),
        "a twenty-second tick with a ten-second suspect threshold"
    );
    config.server.ownership_monitor_tick_ms = 10_000;
    config.validate().unwrap();
}

/// The thresholds are set for a ten-second heartbeat: a live owner whose
/// heartbeat a Group 0 election delayed is not suspect, and the monitor reads
/// what the configuration says.
#[test]
fn ownership_thresholds_cover_a_delayed_heartbeat_and_reach_the_monitor() {
    let mut config = ChunkdbConfig::default();
    assert_eq!(config.server.keepalive_interval_secs, 10);
    assert_eq!(config.server.ownership_suspect_after_secs, 20);
    assert_eq!(config.server.ownership_dead_after_secs, 30);
    config.validate().unwrap();
    let descriptor = config.ownership_monitor_descriptor();
    descriptor.validate().unwrap();
    assert_eq!(descriptor.driver_version, 3);
    assert_eq!(
        descriptor.failure_policy,
        crowdb_protocol::chunk_kv::DomainFailurePolicy::AutomaticSharedStorage
    );
    assert_eq!(descriptor.heartbeat_interval_ms, 1_000);
    assert_eq!(descriptor.suspect_after_ms, 20_000);
    assert_eq!(descriptor.dead_after_ms, 30_000);
    assert_eq!(descriptor.lease_duration_ms, 35_000);

    config.server.keepalive_interval_secs = 1;
    config.server.ownership_suspect_after_secs = 10;
    config.server.ownership_dead_after_secs = 15;
    config.validate().unwrap();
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
    config.server.ownership_suspect_after_secs = 2;
    assert!(config.validate().is_err());
    config.server.ownership_suspect_after_secs = 3;
    config.validate().unwrap();
    config.server.ownership_dead_after_secs = 2;
    assert!(config.validate().is_err());
    // A disabled keep-alive leaves only the order of the two thresholds.
    config.server.keepalive_interval_secs = 0;
    config.server.ownership_suspect_after_secs = 1;
    config.server.ownership_dead_after_secs = 1;
    config.validate().unwrap();
}

/// A refresh is how `ChunkDB` learns that a `DiskIO` stopped heartbeating, so it
/// runs well inside the registration TTL.
#[test]
fn topology_refreshes_every_second_by_default() {
    assert_eq!(ChunkdbConfig::default().topology.refresh_interval_secs, 1);
}

#[test]
fn tracked_config_file_loads_and_validates() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("conf")
        .join("crowdb_chunkdb_config.toml");
    let config = crowdb_common::config::load_from_file::<ChunkdbConfig>(&path).expect("load tracked config");
    assert_eq!(config.server.rpc_workers, 2);
    assert_eq!(config.conversion_io.normal_connections_per_endpoint, 1);
    assert_eq!(
        config.placement.failure_domain_priority,
        FailureDomainPriority::RackFirst
    );
    assert!(!config.placement.allow_degraded_failure_domains);
}

#[test]
fn local_service_accepts_explicit_disabled_conversion_with_default_geometry() {
    let config: ChunkdbConfig = toml::from_str(
        "[deployment]\nmode = \"local\"\nmax_node_failures = 0\n[placement]\nmode = \"unsafe_colocated\"\n[conversion]\nenabled = false\n",
    ).unwrap();
    config.validate().unwrap();
    assert!(!config.conversion.enabled);
    assert!(config.conversion.data_num > 0);
    assert!(config.conversion.code_num > 0);
}

#[test]
fn conversion_io_transport_rejects_zero_resources() {
    let mut config = ChunkdbConfig::default();
    config.conversion_io.priority_connections_per_endpoint = 0;
    assert_eq!(
        config.validate(),
        Err("conversion_io connections and RPC workers must be > 0".to_string())
    );
}

#[test]
fn unsafe_fixture_mode_is_explicit_and_only_available_to_debug_builds() {
    let config: ChunkdbConfig = toml::from_str(
        "[deployment]\nmode = \"test_unsafe_placement\"\n[placement]\nmode = \"unsafe_colocated\"\nallow_unsafe_ec = true\n",
    )
    .unwrap();
    assert_eq!(config.deployment.mode, DeploymentMode::TestUnsafePlacement);
    assert_eq!(config.validate().is_ok(), cfg!(debug_assertions));
}

#[test]
fn placement_policy_parses_both_priorities() {
    let rack: ChunkdbConfig = toml::from_str(
        "[placement]\nfailure_domain_priority = \"rack_first\"\nallow_degraded_failure_domains = true\n",
    )
    .expect("rack-first config parses");
    assert_eq!(
        rack.placement.failure_domain_priority,
        FailureDomainPriority::RackFirst
    );
    assert!(rack.placement.allow_degraded_failure_domains);

    let node: ChunkdbConfig = toml::from_str("[placement]\nfailure_domain_priority = \"node_first\"\n")
        .expect("node-first config parses");
    assert_eq!(
        node.placement.failure_domain_priority,
        FailureDomainPriority::NodeFirst
    );
    assert!(!node.placement.allow_degraded_failure_domains);
}

#[test]
fn unsafe_colocated_placement_mode_is_explicit() {
    let protected: ChunkdbConfig = toml::from_str("").expect("defaults parse");
    assert_eq!(protected.placement.mode, PlacementMode::Protected);

    let colocated: ChunkdbConfig =
        toml::from_str("[placement]\nmode = \"unsafe_colocated\"\n").expect("mode parses");
    assert_eq!(colocated.placement.mode, PlacementMode::UnsafeColocated);
    assert!(colocated.validate().is_err());

    let single: ChunkdbConfig = toml::from_str(
        "[deployment]\nmode = \"local\"\nmax_node_failures = 0\n[placement]\nmode = \"unsafe_colocated\"\n",
    )
    .expect("explicit test mode parses");
    assert_eq!(single.deployment.mode, DeploymentMode::Local);
    single.validate().expect("explicit test mode validates");

    let mut bad_budget = single;
    bad_budget.deployment.max_node_failures = 1;
    assert_eq!(
        bad_budget.validate(),
        Err("local requires max_node_failures = 0".to_string())
    );

    let mut bad_production_budget = ChunkdbConfig::default();
    bad_production_budget.deployment.max_node_failures = 0;
    assert_eq!(
        bad_production_budget.validate(),
        Err("production requires max_node_failures = 1".to_string())
    );

    let mut unsafe_production = protected;
    unsafe_production.placement.allow_unsafe_ec = true;
    assert!(unsafe_production.validate().is_err());
}

#[test]
fn placement_rebalance_defaults_and_enforces_slow_single_move_cycles() {
    let config: ChunkdbConfig = toml::from_str("").expect("defaults parse");
    assert!(config.placement_rebalance.enabled);
    assert_eq!(config.placement_rebalance.scan_interval_secs, 300);
    assert_eq!(config.placement_rebalance.imbalance_threshold_pct, 20);
    assert_eq!(config.placement_rebalance.hysteresis_secs, 900);
    assert_eq!(config.placement_rebalance.max_moves_per_cycle, 1);
    config.validate().expect("defaults validate");

    let mut invalid = config.clone();
    invalid.placement_rebalance.scan_interval_secs = 0;
    assert_eq!(
        invalid.validate(),
        Err("placement_rebalance.scan_interval_secs must be > 0".to_string())
    );

    let mut invalid = config.clone();
    invalid.placement_rebalance.imbalance_threshold_pct = 101;
    assert_eq!(
        invalid.validate(),
        Err("placement_rebalance.imbalance_threshold_pct must be <= 100".to_string())
    );

    let mut invalid = config;
    invalid.placement_rebalance.max_moves_per_cycle = 2;
    assert_eq!(
        invalid.validate(),
        Err("placement_rebalance.max_moves_per_cycle must be 1".to_string())
    );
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
        "--metrics-interval",
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_crowdb-chunkdb"))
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
    assert_eq!(ChunkdbConfig::default().metrics.interval_secs, 5);
    let config: ChunkdbConfig = toml::from_str("[metrics]\ninterval_secs = 1\n").expect("config parses");
    assert_eq!(config.metrics.interval_secs, 1);
}

/// The writer liveness defaults to fifteen minutes. A value too short to leave
/// the owner a window in which to renew before it refuses the writer is
/// rejected.
#[test]
fn writer_liveness_defaults_and_keeps_a_renewal_window() {
    use crowdb_chunkdb::lifecycle::{DEFAULT_WRITER_LIVENESS_MS, MIN_WRITER_LIVENESS_MS};

    let mut config = ChunkdbConfig::default();
    assert_eq!(config.lifecycle.writer_liveness_ms, DEFAULT_WRITER_LIVENESS_MS);
    assert_eq!(DEFAULT_WRITER_LIVENESS_MS, 15 * 60 * 1_000);
    config.validate().expect("the default liveness validates");

    let named: ChunkdbConfig = toml::from_str("[lifecycle]\nwriter_liveness_ms = 20000\n").unwrap();
    assert_eq!(named.lifecycle.writer_liveness_ms, 20_000);
    assert_eq!(
        named.lifecycle.layout_validity_ms,
        config.lifecycle.layout_validity_ms
    );
    named.validate().expect("the shortest liveness validates");

    config.lifecycle.writer_liveness_ms = MIN_WRITER_LIVENESS_MS - 1;
    assert!(config.validate().is_err());
}

/// The oldest write this `ChunkDB` takes a `DiskIO` to admit is five minutes
/// unless the configuration names another age. Zero is rejected.
#[test]
fn write_request_age_defaults_to_five_minutes_and_is_not_zero() {
    use crowdb_chunkdb::lifecycle::DEFAULT_WRITE_REQUEST_AGE_MS;

    let mut config = ChunkdbConfig::default();
    assert_eq!(
        config.lifecycle.max_write_request_age_ms,
        DEFAULT_WRITE_REQUEST_AGE_MS
    );
    assert_eq!(DEFAULT_WRITE_REQUEST_AGE_MS, 5 * 60 * 1_000);
    config.validate().expect("the default age validates");

    let named: ChunkdbConfig = toml::from_str("[lifecycle]\nmax_write_request_age_ms = 5000\n").unwrap();
    assert_eq!(named.lifecycle.max_write_request_age_ms, 5_000);
    assert_eq!(
        named.lifecycle.writer_liveness_ms,
        config.lifecycle.writer_liveness_ms
    );
    named.validate().expect("a named age validates");

    config.lifecycle.max_write_request_age_ms = 0;
    assert!(config.validate().is_err());
}
