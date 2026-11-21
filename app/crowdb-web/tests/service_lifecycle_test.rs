// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use crowdb_console_shared::{
    config::{LocalLaunchSpec, NodeEntry, RackEntry, ServerEntry, ServiceType},
    ConsoleConfig,
};
use crowdb_web::{router, AppState};
use serde_json::{json, Value};
use tower::ServiceExt;

fn config() -> ConsoleConfig {
    let mut config = ConsoleConfig::default();
    config
        .add_rack(RackEntry {
            id: 1,
            name: "r1".into(),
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
    let mut kv = ServerEntry::new("kv-1", "http://127.0.0.1:19191");
    kv.node_id = Some(1);
    config.servers.push(kv);
    config
}

async fn request(app: &axum::Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!(String::from_utf8_lossy(&bytes))),
    )
}

#[tokio::test]
async fn stale_pid_cannot_signal_an_unrelated_process() {
    let workspace = crowdb_test_harness::test_dirs::tempdir_in_test_data("typed-service");
    let mut config = config();
    let mut entry = ServerEntry::new("diskio-1", "http://127.0.0.1:43000");
    entry.service_type = ServiceType::Diskio;
    entry.node_id = Some(1);
    entry.pid = Some(std::process::id());
    config.servers.push(entry);
    config.local_launches.insert(
        "diskio-1".into(),
        LocalLaunchSpec {
            program: "/bin/sleep".into(),
            args: vec!["600".into()],
            workdir: workspace.path().to_string_lossy().into_owned(),
            env: std::collections::BTreeMap::new(),
            env_file: None,
            readiness_url: None,
        },
    );
    let app = router(AppState::with_config(config, None));
    let (status, message) = request(&app, "POST", "/api/services/diskio-1/stop", Value::Null).await;
    assert_eq!(status, StatusCode::CONFLICT, "{message}");
}

#[tokio::test]
async fn deployment_defaults_avoid_cross_service_and_live_listener_conflicts() {
    let mut config = config();
    let occupied = std::net::TcpListener::bind(("0.0.0.0", crowdb_protocol::CHUNKDB_HTTP_BASE)).ok();
    let mut access = ServerEntry::new("access-server-7", "http://127.0.0.1:9092");
    access.service_type = ServiceType::AccessServer;
    config.servers.push(access);
    config.local_launches.insert(
        "access-server-7".into(),
        LocalLaunchSpec {
            env: [("CROWDB_S3_PUBLIC_URI".into(), "http://127.0.0.1:9091".into())].into(),
            ..Default::default()
        },
    );
    let app = router(AppState::with_config(config, None));
    let (status, body) = request(&app, "GET", "/api/deployment-defaults", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["access-server"]["instance_id"], "8");
    let mut ports = std::collections::HashSet::new();
    for values in body.as_object().unwrap().values() {
        for name in ["http_port", "rpc_port", "s3_port", "health_port"] {
            if let Some(port) = values[name].as_u64() {
                assert!(![9091, 9092, 19191].contains(&port));
                if occupied.is_some() {
                    assert_ne!(port, u64::from(crowdb_protocol::CHUNKDB_HTTP_BASE));
                }
                assert!(ports.insert(port));
            }
        }
    }
    let (status, _) = request(
        &app,
        "POST",
        "/api/nodes/1/services/deploy",
        json!({"kind":"chunkdb","instance_id":"1","http_port":9091,"rpc_port":12110}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}
