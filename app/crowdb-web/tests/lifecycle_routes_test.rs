// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The workspace a node's services get under the console's runtime root.

use crowdb_console_shared::ConsoleConfig;
use crowdb_web::AppState;

fn tempdir(tag: &str) -> std::path::PathBuf {
    let base = crowdb_test_harness::test_dirs::test_data_dir();
    let unique = format!(
        "crowdb-web-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = base.join(unique);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn prepare_node_workspace_creates_base_directory_when_missing() {
    // Test the specific regression: prepare_node_workspace should create
    // the base directory (N-{node_id}) before creating subdirectories.
    let dir = tempdir("workspace-missing-base");
    let cfg_path = dir.join("console.toml");
    let state = AppState::with_config(ConsoleConfig::default(), Some(cfg_path.clone()));

    // The runtime_root is the parent of cfg_path (dir), which exists.
    // But N-test-node doesn't exist yet.
    let result = state.prepare_node_workspace("test-node");
    assert!(result.is_ok(), "prepare_node_workspace should succeed");

    let base = dir.join("N-test-node");
    assert!(base.is_dir(), "base directory should be created");
    assert!(base.join("bin").is_dir(), "bin directory should be created");
    assert!(base.join("log").is_dir(), "log directory should be created");
    assert!(
        base.join("waldata").is_dir(),
        "waldata directory should be created"
    );
}
