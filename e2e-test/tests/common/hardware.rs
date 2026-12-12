// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Hardware metadata seeding for E2E tests.

use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::common::{DiskId, HwStatus, NodeValue, RackValue};
use crowdb_protocol::diskdb::rpc::{DiskGroupValue, DiskType, DiskValue};
use crowdb_protocol::key::DiskKey;

pub const RACK_ID: u64 = 1;
pub const NODE_ID: u64 = 10;
pub const DG_ID: u64 = 100;
pub const INSTANCE_ID: u64 = 999;
pub const STORE_ID: u64 = 0;
pub const DATA_GROUP_ID: u64 = 1;

// Small disks: 4 zones × 128 units × 1 MB = 512 MB per disk.
pub const ZONE_SIZE_UNITS: u64 = 128;
pub const UNIT_SIZE_BYTES: u32 = 1024 * 1024; // 1 MB
pub const ZONE_COUNT: u32 = 4;
pub const CAPACITY_UNITS: u64 = ZONE_SIZE_UNITS * ZONE_COUNT as u64;

pub fn make_disk_id(high: u64, low: u64) -> DiskId {
    DiskId { high, low }
}

/// How this case consumes the disks it publishes to Group 0.
#[derive(Clone, Copy)]
pub(crate) enum FixtureMedia {
    Metadata,
    File,
}

impl FixtureMedia {
    pub(crate) async fn install(self, hw: &HardwareClient, key: DiskKey, mut geometry: DiskValue) {
        match self {
            Self::Metadata => {
                crowdb_paxos_kv_client::test_storage::admit_metadata_disk(hw, &key, geometry)
                    .await
                    .unwrap();
            }
            Self::File => {
                let name = format!("medium-{}-{}.json", key.disk_id.high, key.disk_id.low);
                let path =
                    std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap()).join(name);
                let media: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(path).expect("fixture medium")).unwrap();
                geometry.device_path = media["path"].as_str().unwrap().to_owned();
                let backing = serde_json::from_value(media["backing"].clone()).unwrap();
                crowdb_paxos_kv_client::test_storage::admit_file_disk(hw, &key, geometry, backing)
                    .await
                    .unwrap();
            }
        }
    }
}

/// Seed hardware metadata into group 0: rack, node, disk-group, disks,
/// owner lease, and KV-group bind. The `disk_ids` parameter controls
/// how many disks are created.
pub(crate) async fn seed_hardware(hw: &HardwareClient, disk_ids: &[DiskId], media: FixtureMedia) {
    hw.add_rack(
        RACK_ID,
        &RackValue {
            status: HwStatus::Up as i32,
            node_ids: vec![NODE_ID],
            ..Default::default()
        },
    )
    .await
    .expect("add rack");

    hw.add_node(
        RACK_ID,
        NODE_ID,
        &NodeValue {
            status: HwStatus::Up as i32,
            last_used_dg_id: 0,
            disk_group_ids: vec![DG_ID],
            status_changed_at_ms: 0,
            temp_failure_since_ms: None,
            ..Default::default()
        },
    )
    .await
    .expect("add node");

    hw.add_disk_group(
        RACK_ID,
        NODE_ID,
        DG_ID,
        &DiskGroupValue {
            status: HwStatus::Up as i32,
            disk_ids: Vec::new(),
            name: String::new(),
        },
    )
    .await
    .expect("add disk-group");

    for did in disk_ids {
        media
            .install(
                hw,
                DiskKey {
                    rack_id: RACK_ID,
                    node_id: NODE_ID,
                    disk_group_id: DG_ID,
                    disk_id: *did,
                },
                DiskValue {
                    disk_type: DiskType::BlockSsd as i32,
                    capacity_units: CAPACITY_UNITS,
                    zone_size_units: ZONE_SIZE_UNITS,
                    unit_size_bytes: UNIT_SIZE_BYTES,
                    zone_count: ZONE_COUNT,
                    status: HwStatus::Up as i32,
                    device_path: String::new(),
                },
            )
            .await;
    }

    let lease_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
        + 3_600_000;
    hw.set_owner(RACK_ID, NODE_ID, DG_ID, INSTANCE_ID, lease_ms)
        .await
        .expect("set owner");

    hw.set_bind(RACK_ID, NODE_ID, DG_ID, STORE_ID, DATA_GROUP_ID)
        .await
        .expect("set bind");
}

pub fn standard_disk_ids_3() -> Vec<DiskId> {
    (1..=3).map(|low| make_disk_id(0, low)).collect()
}

pub fn standard_disk_ids_4() -> Vec<DiskId> {
    let mut ids = standard_disk_ids_3();
    ids.push(make_disk_id(0xAB, 4));
    ids
}

pub(crate) fn kv_client() -> crowdb_paxos_kv_client::PaxosKvClient {
    super::logging::init();
    let addresses: Vec<String> = serde_json::from_str(&std::env::var("CROWDB_E2E_RPC").unwrap()).unwrap();
    crowdb_paxos_kv_client::PaxosKvClient::new(crowdb_paxos_kv_client::ClientConfig::new(vec![format!(
        "http://{}:7000",
        addresses[0]
    )]))
}
