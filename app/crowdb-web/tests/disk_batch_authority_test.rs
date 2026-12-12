// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/memory_kv.rs"]
mod memory_kv;
#[path = "common/storage_lifecycle.rs"]
mod storage_lifecycle;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use crowdb_protocol::DiskIdExt;
use storage_lifecycle::TestStorageApi;
use tower::ServiceExt;

#[tokio::test]
async fn hardware_membership_has_no_direct_write_route() {
    let fixture = TestStorageApi::start().await;
    let group = "/api/nodes/2/disk-groups/3/disks";
    let disk = fixture.disk.disk_id.to_display_string();
    let before = fixture
        .hardware
        .get_disk_with_revision(&fixture.disk)
        .await
        .unwrap()
        .unwrap();
    for (method, path) in [
        ("POST", group.to_owned()),
        ("POST", format!("{group}/batch")),
        ("DELETE", format!("{group}/{disk}")),
        ("PUT", format!("/api/disks/{disk}/status")),
    ] {
        let response = fixture
            .app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(&path)
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            matches!(
                response.status(),
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
            ),
            "{method} {path}: {}",
            response.status()
        );
    }
    assert_eq!(
        fixture.hardware.list_disks_in_group(1, 2, 3).await.unwrap().len(),
        1
    );
    assert_eq!(
        fixture
            .hardware
            .get_disk_with_revision(&fixture.disk)
            .await
            .unwrap(),
        Some(before)
    );
}
