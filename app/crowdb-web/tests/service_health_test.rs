// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use axum::{body::Body, http::Request};
use crowdb_console_shared::{
    config::{ServerEntry, ServiceType},
    ConsoleConfig,
};
use crowdb_web::{router, AppState};
use serde_json::Value;
use tower::ServiceExt;

async fn servers(app: &axum::Router) -> Value {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/servers")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(response.status().is_success());
    serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 65536).await.unwrap()).unwrap()
}

#[tokio::test]
async fn node_mode_never_interprets_a_cached_pid_in_the_web_host_namespace() {
    let mut config = ConsoleConfig::default();
    let mut entry = ServerEntry::new("chunk-kv-1", "http://127.0.0.1:1");
    entry.node_id = Some(1);
    entry.service_type = ServiceType::ChunkKv;
    entry.pid = Some(std::process::id());
    config.servers.push(entry);
    let state = AppState::with_config(config, None)
        .with_node_monitor("http://127.0.0.1:1")
        .unwrap();
    let app = router(state.clone());
    let observed = servers(&app).await;
    assert!(observed[0]["pid"].is_null());
    assert!(observed[0]["pid_node_id"].is_null());
    assert_eq!(
        state.config.read().unwrap().servers[0].pid,
        Some(std::process::id())
    );
}

#[tokio::test]
async fn remote_access_uses_committed_health_listener_without_local_launch_metadata() {
    use crowdb_console_shared::cluster::NodeHealth;
    use crowdb_web::remote_access_health_for_tests;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new().route("/_crowdb/health/ready", axum::routing::get(|| async { "ready" }));
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config = format!("[health]\nlisten = '{address}'\n[iceberg]\nlisten = '127.0.0.1:1'\n");
    assert_eq!(
        remote_access_health_for_tests(&config, "127.0.0.1").await,
        NodeHealth::Up
    );
    assert_eq!(
        remote_access_health_for_tests(&config, "192.0.2.1").await,
        NodeHealth::Unknown
    );
    let shared = format!("[health]\nlisten = '{address}'\n[s3]\nlisten = '{address}'\n");
    assert_eq!(
        remote_access_health_for_tests(&shared, "127.0.0.1").await,
        NodeHealth::Unknown
    );
    assert_eq!(
        remote_access_health_for_tests("[iceberg]\nlisten = '127.0.0.1:1'", "127.0.0.1").await,
        NodeHealth::Unknown
    );
    task.abort();
    let _ = task.await;
    assert_eq!(
        remote_access_health_for_tests(&config, "127.0.0.1").await,
        NodeHealth::Down
    );
}
