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
async fn kv_takes_its_tunables_from_the_override_of_the_node_and_from_no_argument() {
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

    worker.resume_for_tests().await.unwrap();
    let arguments = started_with(&record).await;
    assert!(
        !arguments.iter().any(|argument| argument == "--config"),
        "without an override KV starts on its defaults: {arguments:?}"
    );
    for tunable in [
        "--binding-monitor-interval",
        "--keepalive-interval",
        "--election-profile",
    ] {
        assert!(
            !arguments.iter().any(|argument| argument == tunable),
            "the monitor passes no tunable argument: {arguments:?}"
        );
    }

    std::fs::create_dir_all(overrides.parent().unwrap()).unwrap();
    std::fs::write(
        &overrides,
        "[server]\nkeepalive_interval_secs = 2\nkeepalive_ttl_secs = 10\n",
    )
    .unwrap();
    std::fs::remove_file(&record).unwrap();
    worker.stop_kv_for_tests().await.unwrap();
    worker.resume_for_tests().await.unwrap();
    let arguments = started_with(&record).await;
    let position = arguments
        .iter()
        .position(|argument| argument == "--config")
        .unwrap_or_else(|| panic!("KV starts with the override as its configuration: {arguments:?}"));
    assert_eq!(arguments[position + 1], overrides.to_string_lossy());
    worker.stop_kv_for_tests().await.unwrap();
}
