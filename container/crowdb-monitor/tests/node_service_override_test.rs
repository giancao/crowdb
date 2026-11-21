// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_monitor::{DeploymentProfile, NodeServiceForTests};
use crowdb_protocol::mgmt::node::{
    deployment::{DeploymentMode, NodeDeploymentOverrides},
    NodeServiceAction, NodeServiceIntent,
};
use std::path::Path;

const COMMITTED: &str = "[server]\ninstance_id = \"7\"\nkv_server_mgmt_seeds = [\"http://10.0.0.1:10135\"]\n";

/// The node profile of the image with its install root under `root`, where
/// the party that starts the container puts the overrides.
fn profile(root: &Path) -> DeploymentProfile {
    let mut profile =
        DeploymentProfile::load(Path::new(env!("CARGO_MANIFEST_DIR")).join("../oci-image/node-profile.toml"))
            .unwrap();
    profile.paths.install_root = root.join("install");
    profile.paths.data_root = root.join("data");
    profile.paths.log_root = root.join("data/log");
    std::fs::create_dir_all(&profile.paths.data_root).unwrap();
    profile
}

fn provide(profile: &DeploymentProfile, kind: &str, text: &str) {
    let directory = profile.paths.install_root.join("etc/overrides");
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join(format!("{kind}.toml")), text).unwrap();
}

fn start(kind: &str, configuration: &str) -> NodeServiceIntent {
    NodeServiceIntent {
        cluster_id: uuid::Uuid::new_v4().to_string(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        node_id: 2,
        service_id: format!("{kind}-2"),
        kind: kind.into(),
        action: NodeServiceAction::Start,
        configuration: configuration.into(),
        environment: std::collections::BTreeMap::new(),
    }
}

#[test]
fn without_an_override_a_service_starts_with_the_committed_file_as_written() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("service-override-absent");
    let profile = profile(root.path());
    // The override of another kind does not apply.
    provide(&profile, "diskdb", "[heartbeat]\ninterval_secs = 2\n");
    assert_eq!(
        NodeServiceForTests::compose_for_tests(&profile, &start("chunkdb", COMMITTED)).unwrap(),
        COMMITTED
    );
}

#[test]
fn an_override_adds_its_keys_to_the_committed_file() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("service-override-merge");
    let profile = profile(root.path());
    provide(
        &profile,
        "chunkdb",
        "[server]\nkeepalive_interval_secs = 2\nkeepalive_ttl_secs = 10\n[topology]\nrefresh_interval_secs = 1\n",
    );
    let composed: toml::Table = toml::from_str(
        &NodeServiceForTests::compose_for_tests(&profile, &start("chunkdb", COMMITTED)).unwrap(),
    )
    .unwrap();
    let server = composed["server"].as_table().unwrap();
    assert_eq!(server["instance_id"].as_str(), Some("7"));
    assert_eq!(
        server["kv_server_mgmt_seeds"].as_array().unwrap()[0].as_str(),
        Some("http://10.0.0.1:10135")
    );
    assert_eq!(server["keepalive_interval_secs"].as_integer(), Some(2));
    assert_eq!(server["keepalive_ttl_secs"].as_integer(), Some(10));
    assert_eq!(
        composed["topology"]["refresh_interval_secs"].as_integer(),
        Some(1)
    );
}

#[test]
fn an_override_cannot_change_what_the_committed_file_sets() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("service-override-committed-key");
    let profile = profile(root.path());
    for text in [
        "[server]\ninstance_id = \"8\"\n",
        "[server]\nkv_server_mgmt_seeds = []\n",
        "server = 1\n",
    ] {
        provide(&profile, "chunkdb", text);
        let error =
            NodeServiceForTests::compose_for_tests(&profile, &start("chunkdb", COMMITTED)).unwrap_err();
        assert!(
            error.to_string().contains("changes the committed key server"),
            "{error}"
        );
    }
}

#[test]
fn a_malformed_override_is_refused() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("service-override-malformed");
    let profile = profile(root.path());
    provide(&profile, "chunkdb", "[server\n");
    let error = NodeServiceForTests::compose_for_tests(&profile, &start("chunkdb", COMMITTED)).unwrap_err();
    assert!(error.to_string().contains("service override"), "{error}");
}

/// The production policy judges what the service would start with: an
/// override cannot bring in what a committed file may not contain.
#[tokio::test]
async fn production_policy_applies_to_what_an_override_adds() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("service-override-policy");
    let profile = profile(root.path());
    let inputs = NodeDeploymentOverrides {
        mode: Some(DeploymentMode::Production),
        ..NodeDeploymentOverrides::default()
    };
    crowdb_monitor::accept_node_policy(
        &profile.paths.data_root,
        &inputs,
        &NodeDeploymentOverrides::default(),
    )
    .unwrap();
    std::fs::create_dir_all(&profile.paths.log_root).unwrap();
    provide(&profile, "chunkdb", "[deployment]\nmode = \"local\"\n");
    provide(&profile, "chunk-kv", "[storage]\nstream_mirror_copies = 1\n");
    let mut services = NodeServiceForTests::new_for_tests(profile.clone()).await.unwrap();
    for kind in ["chunkdb", "chunk-kv"] {
        let error = services
            .execute_for_tests(start(kind, COMMITTED))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("production node policy"),
            "{kind}: {error}"
        );
        assert!(!profile.paths.data_root.join("services").exists());
    }
}
