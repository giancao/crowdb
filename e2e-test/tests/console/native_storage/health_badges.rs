// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Publish scoped health evidence for the browser after real file admission.

use super::TestNativeContext;
use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::common::HwStatus;
use reqwest::Method;
use serde_json::{json, Value};
use std::time::Duration;

pub(in super::super) async fn prepare_health_badges(context: &TestNativeContext) {
    // Pause every allocator while the browser observes the selected health states.
    for node in 1..=3 {
        context
            .api(
                Method::POST,
                &format!("/api/services/diskdb-{node}/stop"),
                json!({}),
                200,
            )
            .await;
    }
    let hardware = HardwareClient::from_shared(context.kv.clone());
    let states = [
        HwStatus::Init,
        HwStatus::Maintenance,
        HwStatus::Suspect,
        HwStatus::Missing,
        HwStatus::Bad,
        HwStatus::Offline,
    ];
    for (index, status) in states.into_iter().enumerate() {
        let group = 554 + index as u64;
        context
            .api(
                Method::POST,
                "/api/nodes/1/disk-groups",
                json!({"id":group,"store_id":1,"group_id":1}),
                201,
            )
            .await;
        let operation = uuid::Uuid::new_v4().to_string();
        context
            .api(
                Method::POST,
                "/api/nodes/1/disk-files",
                json!({"operation_id":operation,"disk_group_id":group,
            "capacity_bytes":64 * 1024 * 1024,"sparse":true}),
                202,
            )
            .await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let state = context
                    .api(
                        Method::GET,
                        &format!("/api/nodes/1/disk-files/{operation}"),
                        Value::Null,
                        200,
                    )
                    .await;
                match state["phase"].as_str().unwrap() {
                    "waiting-for-diskio" => break,
                    "failed" | "unknown" => panic!("file admission failed: {state}"),
                    _ => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .expect("file was admitted before publishing health");
        let disks = hardware
            .get_disk_group(1, 1, group)
            .await
            .unwrap()
            .unwrap()
            .value
            .disk_ids;
        assert_eq!(disks.len(), 1);
        hardware.set_disk_group_status(1, 1, group, status).await.unwrap();
        hardware
            .set_disk_status(1, 1, group, &disks[0], status)
            .await
            .unwrap();
    }
}
