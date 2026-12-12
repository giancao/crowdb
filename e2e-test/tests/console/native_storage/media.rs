// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Admission of the native fixture files with their measured physical identities.

use super::TestNativeContext;
use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::{
    common::{DiskId, HwStatus},
    diskdb::rpc::DiskValue,
    key::DiskKey,
};
use reqwest::Method;
use serde_json::Value;

pub(super) async fn admit(context: &TestNativeContext, units: [u64; 3], profile: &Value) {
    let sizes = profile["disk_gib"].as_array().unwrap();
    let zones = profile["zone_gib"].as_array().unwrap();
    let backings = profile["backings"].as_array().unwrap();
    assert_eq!((sizes.len(), zones.len(), backings.len()), (3, 3, 3));
    let hardware = HardwareClient::from_shared(context.kv.clone());
    for node in 1..=3 {
        let index = usize::try_from(node - 1).unwrap();
        let capacity = sizes[index].as_u64().unwrap() * 1024_u64.pow(3);
        let zone = zones[index].as_u64().unwrap() * 1024_u64.pow(3);
        let path = format!("/opt/crowdb/data/disks/disk-{node}.img");
        let rack = hardware
            .list_nodes()
            .await
            .unwrap()
            .into_iter()
            .find(|(_, id, _)| *id == node)
            .unwrap()
            .0;
        assert_eq!(backings[index]["path"], path);
        assert_eq!(backings[index]["physical_backing"]["capacity_bytes"], capacity);
        crowdb_paxos_kv_client::test_storage::admit_file_disk(
            &hardware,
            &DiskKey {
                rack_id: rack,
                node_id: node,
                disk_group_id: node,
                disk_id: DiskId { high: 0, low: node },
            },
            DiskValue {
                disk_type: 0,
                capacity_units: capacity / units[index],
                zone_size_units: zone / units[index],
                unit_size_bytes: u32::try_from(units[index]).unwrap(),
                zone_count: u32::try_from(capacity / zone).unwrap(),
                status: HwStatus::Up as i32,
                device_path: path,
            },
            serde_json::from_value(backings[index]["physical_backing"].clone()).unwrap(),
        )
        .await
        .unwrap();
        let rows = context
            .api(
                Method::GET,
                &format!("/api/nodes/{node}/disk-groups/{node}/disks"),
                Value::Null,
                200,
            )
            .await;
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["capacity_bytes"], capacity);
    }
}
