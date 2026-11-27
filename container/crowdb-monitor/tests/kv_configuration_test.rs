// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/member_trust.rs"]
mod trust;

use crowdb_monitor::{
    accept_member_trust_for_tests, accept_node_policy, DeploymentProfile, NodeServiceForTests,
};
use crowdb_protocol::mgmt::node::deployment::NodeDeploymentOverrides;
use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};

/// The arguments the KV program was last started with, one per line.
async fn started_with(record: &Path) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(text) = std::fs::read_to_string(record) {
            if text.ends_with("--end\n") {
                return text.lines().map(str::to_owned).collect();
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the KV program did not record its arguments"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn kv_starts_from_a_generated_file_with_the_override_of_the_node_merged_in() {
    let directory = crowdb_test_harness::test_dirs::tempdir_in_test_data("kv-configuration");
    let root = directory.path();
    accept_node_policy(
        root,
        &NodeDeploymentOverrides::default(),
        &NodeDeploymentOverrides {
            initial_voters: Some(3),
            ..Default::default()
        },
    )
    .unwrap();
    accept_member_trust_for_tests(root, &trust::fixture(root)).unwrap();
    let mut profile =
        DeploymentProfile::load(Path::new(env!("CARGO_MANIFEST_DIR")).join("../oci-image/node-profile.toml"))
            .unwrap();
    profile.paths.install_root = root.join("install");
    profile.paths.data_root = root.to_path_buf();
    profile.paths.log_root = root.join("log");
    profile.paths.run_root = root.join("run");
    std::fs::create_dir_all(&profile.paths.log_root).unwrap();
    std::fs::create_dir_all(&profile.paths.run_root).unwrap();
    let program = root.join("kv-program");
    let record = root.join("kv-arguments");
    std::fs::write(
        &program,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" --end > {record}.next\nmv {record}.next {record}\nexec sleep 60\n",
            record = record.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    for service in &mut profile.services {
        service.program = program.clone();
    }
    let overrides = profile.paths.install_root.join("etc/overrides/kv.toml");
    let mut worker = NodeServiceForTests::new_for_tests(profile).await.unwrap();

    // The monitor decides identity, listeners and paths and passes them in a
    // file; the command line names that file and the log directory.
    let config = root.join("run/kv.toml");
    let expected = [
        "--config".to_owned(),
        config.to_string_lossy().into_owned(),
        "--log-dir".to_owned(),
        root.join("log/kv").to_string_lossy().into_owned(),
        "--log".to_owned(),
        "--end".to_owned(),
    ];
    worker.resume_for_tests().await.unwrap();
    assert_eq!(started_with(&record).await, expected);
    let generated: toml::Table = toml::from_str(&std::fs::read_to_string(&config).unwrap()).unwrap();
    assert_eq!(
        generated.keys().collect::<Vec<_>>(),
        ["node"],
        "without an override the file holds only what the node decides"
    );
    let node = generated["node"].as_table().unwrap();
    let node_id = node["node_id"].as_integer().unwrap();
    assert_eq!(node["instance_id"].as_integer(), Some(node_id));
    assert_eq!(
        node["root"].as_str(),
        Some(root.join(format!("kv/node-{node_id}")).to_str().unwrap())
    );
    assert_eq!(node["recovery_root"].as_str(), root.to_str());
    assert!(node["management_port"].as_integer().unwrap() > 0);
    let ports = node["rpc_ports"].as_array().unwrap();
    assert_eq!(ports.len(), 2);
    assert_eq!(ports[1].as_integer().unwrap(), ports[0].as_integer().unwrap() + 1);
    assert!(node["group0_management_seeds"].is_array());

    std::fs::create_dir_all(overrides.parent().unwrap()).unwrap();
    std::fs::write(
        &overrides,
        "[server]\nkeepalive_interval_secs = 2\nkeepalive_ttl_secs = 10\n",
    )
    .unwrap();
    std::fs::remove_file(&record).unwrap();
    worker.stop_kv_for_tests().await.unwrap();
    worker.resume_for_tests().await.unwrap();
    assert_eq!(started_with(&record).await, expected);
    let composed: toml::Table = toml::from_str(&std::fs::read_to_string(&config).unwrap()).unwrap();
    assert_eq!(composed["node"], generated["node"]);
    assert_eq!(
        composed["server"]["keepalive_interval_secs"].as_integer(),
        Some(2)
    );
    assert_eq!(composed["server"]["keepalive_ttl_secs"].as_integer(), Some(10));
    worker.stop_kv_for_tests().await.unwrap();

    // An override cannot move the server: the keys the node decides are its own.
    std::fs::write(&overrides, "[node]\nroot = \"/elsewhere\"\n").unwrap();
    let error = worker.resume_for_tests().await.unwrap_err();
    assert!(
        error.to_string().contains("changes the generated key node.root"),
        "{error}"
    );
}
