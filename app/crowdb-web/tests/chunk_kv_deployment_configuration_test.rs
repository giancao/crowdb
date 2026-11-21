// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/bound_node.rs"]
mod bound_node;
#[path = "common/memory_kv.rs"]
mod memory_kv;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use crowdb_console_shared::ConsoleConfig;
use crowdb_web::router;
use serde_json::{json, Value};
use tower::ServiceExt;

async fn submit(body: Value) -> (StatusCode, String) {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("chunk-kv-deployment");
    let node = bound_node::TestBoundNode::start(ConsoleConfig::default(), root.path()).await;
    let response = router(node.state.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/nodes/1/services/deploy")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn body() -> Value {
    json!({"kind":"chunk-kv","instance_id":1,"http_port":7400,"rpc_port":7401,"metadata_store_id":0})
}

#[tokio::test]
async fn invalid_stream_geometry_is_rejected_before_execution() {
    for bytes in [0, 1024 * 1024 - 1, 256 * 1024 * 1024 + 1] {
        let mut request = body();
        request["stream_chunk_capacity_bytes"] = json!(bytes);
        let (status, message) = submit(request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(message.contains("Stream chunk capacity"));
    }
}
