// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::path::Path;

use crowdb_access_server::config::{load_args, AccessConfig, SmallWriteConfig};
use crowdb_common::config::{load_from_file, BaseConfig};

#[test]
fn all_access_frontends_share_the_serialized_chunk_kv_rpc_class_settings() {
    let mut config = AccessConfig::default();
    let native = crowdb_rpc_ffi::RdmaConfig {
        enabled: true,
        ..crowdb_rpc_ffi::RdmaConfig::default()
    };
    config.common.chunk_kv_rpc.metadata_rdma =
        Some(native.clone().with_control_data_capacity(65_536).unwrap());
    config.common.chunk_kv_rpc.aggregate_rdma = Some(native.with_control_data_capacity(262_144).unwrap());
    config.validate().unwrap();
    let encoded = serde_json::to_vec(&config).unwrap();
    let decoded: AccessConfig = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded.common.chunk_kv_rpc, config.common.chunk_kv_rpc);
    config
        .common
        .chunk_kv_rpc
        .metadata_rdma
        .as_mut()
        .unwrap()
        .wire_layout = crowdb_rpc_ffi::RdmaWireLayout::Contiguous;
    assert!(config.validate().unwrap_err().contains("metadata_rdma"));
}

#[test]
fn tracked_access_configs_load_and_set_bounded_read_resources() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let canonical: AccessConfig =
        load_from_file(&root.join("conf/crowdb_access_server_config.toml")).unwrap();
    let (config, expected_ec, expected_threshold, expected_budget) = (canonical, (8, 4), 7_549_748, 1);
    assert_eq!(config.deployment.max_node_failures, expected_budget);
    assert_eq!(config.read.stream_slots, 3);
    assert_eq!(config.read.stream_window_bytes, 1024 * 1024);
    assert_eq!(config.read.global_stream_bytes, 256 * 1024 * 1024);
    assert_eq!(config.read.recovery_memory_bytes, 256 * 1024 * 1024);
    assert_eq!(config.read.policy().stream_slots, 3);
    assert_eq!(config.small_write.memory_budget_bytes, 1280 * 1024 * 1024);
    assert_eq!(config.small_write.disk_block_bytes, 1024 * 1024);
    assert_eq!(
        (config.small_write.ec_data, config.small_write.ec_code),
        expected_ec
    );
    assert_eq!(
        (config.s3.ec_data, config.s3.ec_code),
        (Some(expected_ec.0), Some(expected_ec.1))
    );
    assert_eq!(
        config
            .iceberg_large_write()
            .unwrap()
            .object_write_threshold(config.iceberg_small_write().threshold_ratio),
        expected_threshold
    );
    assert_eq!(config.small_write.policy().max_pipelines, 32);
    assert!(config.s3.listen.is_some());
    assert!(config.iceberg.listen.is_some());
    assert_eq!(config.dataset.max_in_flight, 8);
    assert_eq!(config.dataset.max_batch_size, 10_000);
    assert_eq!(config.iceberg.native_budget_bytes, Some(256 * 1024 * 1024));
    assert_eq!(config.s3.list_scan_bytes, Some(4 * 1024 * 1024));
    assert_eq!(config.iceberg.gc.kv_bytes, Some(64 * 1024 * 1024));
    assert_eq!(config.iceberg.file_grant_ttl_ms, Some(1_800_000));
}

#[test]
fn deployment_rejects_mismatched_node_failure_budget() {
    let mut config = AccessConfig::default();
    config.deployment.max_node_failures = 0;
    assert_eq!(
        config.validate(),
        Err("production requires max_node_failures = 1".to_string())
    );
}

#[test]
fn config_argument_is_removed_from_service_commands() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let path = root.join("conf/crowdb_access_server_config.toml");
    let (_, remaining) = load_args(vec![
        "serve".into(),
        "--config".into(),
        path.display().to_string(),
    ])
    .unwrap();
    assert_eq!(remaining, ["serve"]);
    assert!(load_args(vec!["--config".into()]).is_err());
}

#[test]
fn invalid_read_budget_is_rejected() {
    let mut config = AccessConfig::default();
    config.read.stream_slots = 0;
    assert!(config.validate().is_err());
    config.read.stream_slots = 3;
    config.small_write.memory_budget_bytes = 1;
    assert!(config.validate().is_err());
}

#[test]
fn dataset_listener_limits_are_bounded() {
    let mut config = AccessConfig::default();
    config.dataset.max_in_flight = 0;
    assert!(config.validate().is_err());
    config.dataset.max_in_flight = 1;
    config.dataset.max_batch_size = 0;
    assert!(config.validate().is_err());
    config.dataset.max_batch_size = 10_000;
    config.dataset.listen = Some("not-an-address".into());
    assert!(config.validate().is_err());
}

#[test]
fn small_threshold_uses_strip_data_capacity_for_ec_and_mirror() {
    let mut config = AccessConfig::default();
    let threshold = |config: &AccessConfig| {
        config
            .iceberg_large_write()
            .unwrap()
            .object_write_threshold(config.iceberg_small_write().threshold_ratio)
    };
    assert_eq!(threshold(&config), 7_549_748);
    config.iceberg.ec_data = Some(4);
    assert_eq!(threshold(&config), 3_774_874);
    config.small_write.disk_block_bytes = 512 * 1024;
    config.iceberg.large_mirror_copies = Some(2);
    assert_eq!(threshold(&config), 471_860);
    config.small_write.disk_block_bytes = 1024 * 1024;
    assert_eq!(threshold(&config), 943_719);
}

#[test]
fn dataset_shared_capacity_matches_the_active_dedicated_layout() {
    let mut config = AccessConfig::default();
    for (data, mirrors, expected) in [(8, None, 7_549_748), (4, None, 3_774_874), (4, Some(2), 943_719)] {
        config.small_write.ec_data = data;
        config.dataset.large_mirror_copies = mirrors;
        let boundary = config
            .dataset_large_write()
            .object_write_threshold(config.small_write.threshold_ratio);
        assert_eq!(boundary, expected);
        assert_eq!(config.dataset_small_write().object_limit, boundary - 1);
    }
}

#[test]
fn unsupported_disk_block_size_is_rejected_before_routing() {
    let mut config = AccessConfig::default();
    config.small_write.disk_block_bytes = 0;
    assert!(config.validate().is_err());
    config.small_write.disk_block_bytes = 2 * 1024 * 1024;
    assert!(config.validate().is_err());
    config.small_write.disk_block_bytes = 3 * 1024;
    assert!(config.validate().is_err());
    config.small_write.disk_block_bytes = 768 * 1024;
    assert!(config.validate().is_err());
}

#[test]
fn protocol_small_write_overrides_are_independent() {
    let mut config = AccessConfig::default();
    config.s3.small_write = Some(SmallWriteConfig {
        ec_data: 4,
        ec_code: 2,
        ..SmallWriteConfig::default()
    });
    config.iceberg.small_write = Some(SmallWriteConfig {
        ec_data: 2,
        ec_code: 1,
        ..SmallWriteConfig::default()
    });
    assert!(config.validate().is_ok());
    assert_eq!(config.s3_small_write().ec_data, 4);
    assert_eq!(config.iceberg_small_write().ec_data, 2);
    config.s3.small_write.as_mut().unwrap().chunk_capacity_bytes = 32 * 1024 * 1024;
    assert_eq!(config.s3_small_write().policy().chunk_capacity, 32 * 1024 * 1024);
    assert_eq!(
        config.iceberg_small_write().policy().chunk_capacity,
        256 * 1024 * 1024
    );
    assert_eq!(
        config.iceberg_small_write().policy().small_strip_prefetch_count,
        32
    );
    assert_eq!(config.small_write.ec_data, 8);
}

#[test]
fn independent_health_listener_rejects_data_listener_ports() {
    use crowdb_common::config::BaseConfig;
    let mut config = crowdb_access_server::config::AccessConfig::default();
    config.s3.listen = Some("0.0.0.0:9091".into());
    config.iceberg.listen = Some("0.0.0.0:9092".into());
    config.health.listen = Some("127.0.0.1:9094".into());
    config.validate().unwrap();
    for value in ["127.0.0.1:9091", "127.0.0.1:9092", "127.0.0.1:0", "invalid"] {
        config.health.listen = Some(value.into());
        assert!(config.validate().is_err(), "{value}");
    }
}

#[test]
fn local_one_and_three_node_mirrors_are_explicit_and_never_relax_production() {
    use crowdb_access_server::config::DeploymentMode;
    // What the console generates for a local deployment, before the copies.
    let local = r#"
        [deployment]
        mode = "local"
        max_node_failures = 0
        [common]
        management_seeds = ["http://127.0.0.1:10135"]
        [small_write]
        conversion_enabled = false
        mirror_copies = 1
        ec_data = 2
        ec_code = 1
        [s3]
        listen = "0.0.0.0:7135"
        tenant = "default"
        region = "us-east-1"
        large_mirror_copies = 1
        [iceberg]
        listen = "0.0.0.0:8135"
        large_mirror_copies = 1
    "#;
    let file = tempfile::Builder::new().suffix(".toml").tempfile().unwrap();
    std::fs::write(file.path(), local).unwrap();
    for copies in [1, 2] {
        let mut config: AccessConfig = load_from_file(file.path()).unwrap();
        config.small_write.mirror_copies = Some(copies);
        config.s3.small_write = None;
        config.iceberg.small_write = None;
        config.s3.large_mirror_copies = Some(copies);
        config.iceberg.large_mirror_copies = Some(copies);
        config.validate().unwrap();
        assert_eq!(config.deployment.mode, DeploymentMode::Local);
        let dataset = config.dataset_small_write();
        assert_eq!(dataset.mirror_copies, copies);
        assert_eq!(
            dataset.chunk_type,
            crowdb_protocol::chunkdb::rpc::ChunkType::DatasetShared
        );
        assert!(!dataset.conversion_enabled);
        config.small_write.conversion_enabled = true;
        assert!(config.validate().is_err());
        config.small_write.conversion_enabled = false;
        config.deployment.mode = DeploymentMode::Production;
        assert!(
            config.validate().is_err(),
            "local loss budget must never become production protection"
        );
    }
}

#[test]
fn dataset_reclaim_grace_is_configurable() {
    let mut config = crowdb_access_server::config::AccessConfig::default();
    assert_eq!(config.dataset.reclaim_grace_seconds, 1200);
    config.dataset.reclaim_grace_seconds = 1;
    config.validate().unwrap();
    config.dataset.reclaim_grace_seconds = 0;
    assert!(config.validate().unwrap_err().contains("reclaim_grace_seconds"));
}

#[test]
fn iceberg_file_grant_lifetime_is_thirty_minutes_unless_configured_within_bounds() {
    let mut config = AccessConfig::default();
    assert_eq!(config.iceberg_file_grant_ttl_ms(), 1_800_000);
    for accepted in [1_000, 4_000, 1_800_000] {
        config.iceberg.file_grant_ttl_ms = Some(accepted);
        config.validate().unwrap();
        assert_eq!(config.iceberg_file_grant_ttl_ms(), accepted);
    }
    for rejected in [0, 999, 1_800_001] {
        config.iceberg.file_grant_ttl_ms = Some(rejected);
        assert!(config.validate().unwrap_err().contains("file_grant_ttl_ms"));
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("access.toml");
    std::fs::write(&path, "[iceberg]\nfile_grant_ttl_ms = 4000\n").unwrap();
    let loaded: AccessConfig = load_from_file(&path).unwrap();
    assert_eq!(loaded.iceberg_file_grant_ttl_ms(), 4_000);
    std::fs::write(&path, "[iceberg]\nfile_grant_ttl_ms = 999\n").unwrap();
    assert!(load_from_file::<AccessConfig>(&path).is_err());
}

#[test]
fn credentials_require_a_bounded_private_regular_file_and_exact_keys() {
    use crowdb_access_server::config::AccessSecrets;
    use std::fs;
    use std::os::unix::fs::{symlink, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("credentials");
    let master = "a".repeat(64);
    fs::write(&path, format!("CROWDB_S3_MASTER_KEY={master}\n")).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let secrets = AccessSecrets::load(Some(&path)).unwrap();
    assert_eq!(
        secrets.dataset().unwrap(),
        crowdb_protocol::dataset_auth::deployment_bearer(&master)
    );
    assert!(!secrets.has_iceberg_credentials());
    let alias = dir.path().join("link");
    symlink(&path, &alias).unwrap();
    assert!(AccessSecrets::load(Some(&alias)).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(AccessSecrets::load(Some(&path)).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    for invalid in [
        "UNKNOWN=x\n",
        "CROWDB_DATASET_READ_TOKEN=\n",
        "CROWDB_DATASET_READ_TOKEN=x\nCROWDB_DATASET_READ_TOKEN=y\n",
        &"a".repeat(4097),
    ] {
        fs::write(&path, invalid).unwrap();
        assert!(AccessSecrets::load(Some(&path)).is_err());
    }
    fs::write(
        &path,
        "CROWDB_DATASET_READ_TOKEN=dataset-only\nCROWDB_ICEBERG_READ_TOKEN=reader\n",
    )
    .unwrap();
    let incomplete = AccessSecrets::load(Some(&path)).unwrap();
    assert_eq!(incomplete.dataset().unwrap(), "dataset-only");
    assert!(incomplete.has_iceberg_credentials());
    assert!(incomplete.iceberg().is_err());
}
