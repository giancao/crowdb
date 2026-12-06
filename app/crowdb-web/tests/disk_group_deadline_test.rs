// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use axum::http::StatusCode;
use crowdb_console_shared::{
    config::{NodeEntry, RackEntry, ServerEntry},
    ConsoleConfig,
};
use crowdb_web::AppState;

#[tokio::test]
async fn unresponsive_authority_bounds_creation_and_fences_duplicate_unknown_outcomes() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let upstream = axum::Router::new().fallback(|| async { std::future::pending::<StatusCode>().await });
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    // Discovery tries seeds sequentially, with a five-second budget per seed.
    // Two unresponsive seeds keep provisioning active beyond its HTTP deadline.
    let second_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second_origin = format!("http://{}", second_listener.local_addr().unwrap());
    let second_task = tokio::spawn(async move {
        let upstream = axum::Router::new().fallback(|| async { std::future::pending::<StatusCode>().await });
        axum::serve(second_listener, upstream).await.unwrap();
    });
    let mut config = ConsoleConfig::default();
    config
        .add_rack(RackEntry {
            id: 1,
            name: String::new(),
        })
        .unwrap();
    config
        .add_node(NodeEntry {
            id: 1,
            rack_id: 1,
            host: "127.0.0.1".into(),
            ssh_port: 22,
            ssh_user: String::new(),
            ssh_key: None,
            ssh_password: None,
            ssh_credential_ref: None,
        })
        .unwrap();
    let mut server = ServerEntry::new("1", origin);
    server.node_id = Some(1);
    config.servers.push(server);
    let mut second_server = ServerEntry::new("2", second_origin);
    second_server.node_id = Some(1);
    config.servers.push(second_server);
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("disk-group-deadline");
    let state = AppState::with_runtime_root(config, root.path().to_owned());
    // The handler is called past the node guard, which would refuse before
    // an unresponsive authority is asked anything.
    let request = || {
        crowdb_web::lifecycle::http_add_node_disk_group(
            axum::extract::State(state.clone()),
            axum::extract::Path(1),
            axum::Json(
                serde_json::from_value(
                    serde_json::json!({"id":1,"store_id":1,"group_id":1,"name":"storage"}),
                )
                .unwrap(),
            ),
        )
    };
    let started = std::time::Instant::now();
    let (status, diagnostic) = request().await.unwrap_err();
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(
        diagnostic.0.error.contains("outcome unknown after 8 seconds"),
        "{}",
        diagnostic.0.error
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(9));
    let (repeated, _) = request().await.unwrap_err();
    assert_eq!(repeated, StatusCode::CONFLICT);
    assert!(state.config.read().unwrap().disk_groups.is_empty());
    task.abort();
    second_task.abort();
}
