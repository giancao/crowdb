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
use crowdb_web::{router, AppState};
use tower::ServiceExt;

#[tokio::test]
async fn file_creation_is_refused_before_the_node_is_bound() {
    let app = router(AppState::default());
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/nodes/1/disk-files")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"operation_id":"12345678-1234-4234-8234-123456789abc","disk_group_id":1}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/nodes/1/disk-files/not-a-uuid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn supplied_candidate_routes_reject_invalid_intent_and_wait_for_a_bound_node() {
    let app = router(AppState::default());
    for (uri, expected) in [
        ("/api/nodes/1/disk-candidates?limit=17", StatusCode::BAD_REQUEST),
        (
            "/api/nodes/1/disk-candidates?after=not-a-uuid",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/nodes/1/disk-candidates/00000000-0000-0000-0000-000000000000",
            StatusCode::BAD_REQUEST,
        ),
        ("/api/nodes/1/disk-candidates", StatusCode::CONFLICT),
    ] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "{uri}");
    }
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("supplied-candidate-intent");
    let node =
        bound_node::TestBoundNode::start(crowdb_console_shared::ConsoleConfig::default(), root.path()).await;
    let response = router(node.state.clone()).oneshot(Request::builder().method("POST").uri("/api/nodes/1/disk-candidates")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"operation_id":"12345678-1234-4234-8234-123456789abc","disk_group_id":7,"medium":{"path":"/opt/crowdb/data/disks/file","backend":"file","backing_identity":"file:1:2","resource_identity":"file:1:2","capacity_bytes":67108864,"media_type":null,"initialize":false}}"#)).unwrap())
        .await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}
