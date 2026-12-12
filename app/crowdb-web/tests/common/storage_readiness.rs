// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::{
    common::{DiskId, HwStatus, NodeValue, RackValue},
    diskdb::rpc::DiskValue,
};

pub async fn publish_disk(hardware: &HardwareClient) {
    hardware
        .add_rack(
            1,
            &RackValue {
                node_ids: vec![1],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    hardware
        .add_node(
            1,
            1,
            &NodeValue {
                disk_group_ids: vec![11, 12],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let key = crowdb_protocol::key::DiskKey {
        rack_id: 1,
        node_id: 1,
        disk_group_id: 11,
        disk_id: DiskId { high: 0, low: 11 },
    };
    crowdb_paxos_kv_client::test_storage::admit_metadata_disk(
        hardware,
        &key,
        DiskValue {
            status: HwStatus::Up as i32,
            capacity_units: 64,
            zone_size_units: 64,
            zone_count: 1,
            unit_size_bytes: 4096,
            ..Default::default()
        },
    )
    .await
    .unwrap();
}
