// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use crowdb_paxos_kv::cluster::{
    group::PxGroup, paxos_kv_server::PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole,
};
use crowdb_paxos_kv_client::{ClientConfig, HardwareClient, PaxosKvClient};
use crowdb_protocol::{
    common::{DiskId, HwStatus, NodeValue, RackValue},
    disk_storage::{DiskStorageRecord, PhysicalBacking},
    diskdb::rpc::{DiskGroupValue, DiskValue},
    key::{DiskKey, TextKey},
    mgmt::node::storage::DiskBackend,
};

pub struct TestStorage {
    store: Arc<PxKvStore>,
    pub hardware: HardwareClient,
}

impl TestStorage {
    pub async fn start() -> Self {
        let fixture = Self::start_without_registry().await;
        fixture.set_hosts(&[(2, 1, "host-a")], true).await;
        fixture
    }

    /// Inject an inconsistent membership directly at the storage validation boundary.
    #[allow(dead_code)]
    pub async fn seed_membership_without_receipt(&self, key: DiskKey, geometry: &DiskValue) {
        self.hardware
            .kv()
            .put(
                0,
                0,
                key.to_path().as_bytes(),
                &serde_json::to_vec(geometry).unwrap(),
                None,
            )
            .await
            .unwrap();
    }

    pub async fn start_without_registry() -> Self {
        let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
        for group in [0, 1] {
            store.add_group(PxGroup::new(
                group,
                PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
            ));
        }
        store.start().await.unwrap();
        let client = PaxosKvClient::new(ClientConfig::new(vec![]));
        client.seed_leader(0, 0, store.listen_addr().unwrap().to_string());
        client.seed_leader(0, 1, store.listen_addr().unwrap().to_string());
        let hardware = HardwareClient::new(client);
        hardware
            .add_rack(
                1,
                &RackValue {
                    node_ids: vec![2],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        hardware
            .add_node(
                1,
                2,
                &NodeValue {
                    disk_group_ids: vec![3],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        hardware
            .add_disk_group(1, 2, 3, &DiskGroupValue::default())
            .await
            .unwrap();
        Self { store, hardware }
    }

    /// Replace this isolated fixture's complete deployment snapshot.
    pub async fn set_hosts(&self, hosts: &[(u64, u64, &str)], confirmed: bool) {
        let nodes: Vec<_> = hosts
            .iter()
            .map(|(node, rack, host)| {
                serde_json::json!({
                    "node_id":node,"rack_id":rack,"physical_host_id":host,"confirmed":confirmed,"cancelled":false,
                    "discovery_id":format!("00000000-0000-4000-8000-{node:012x}"),
                    "operation_id":format!("10000000-0000-4000-8000-{node:012x}"),
                    "host":"127.0.0.1","ssh_port":22,"ssh_user":"fixture",
                })
            })
            .collect();
        self.hardware
            .kv()
            .put(
                0,
                0,
                b"/deployment/nodes",
                &serde_json::to_vec(&serde_json::json!({"cluster_id":"owned-cluster","nodes":nodes}))
                    .unwrap(),
                None,
            )
            .await
            .unwrap();
    }
}

impl Drop for TestStorage {
    fn drop(&mut self) {
        self.store.stop();
    }
}

pub fn record(low: u64) -> DiskStorageRecord {
    DiskStorageRecord {
        version: 2,
        physical_backing: PhysicalBacking {
            physical_host_id: "host-a".into(),
            resource_identity: format!("file:10:{low}"),
            capacity_bytes: 4096 * 4096,
        },
        operation_id: format!("operation-{low}"),
        rack_id: 1,
        node_id: 2,
        disk_group_id: 3,
        disk_id: DiskId { high: 4, low },
        backend: DiskBackend::File,
        backing_identity: format!("file:10:{low}"),
        media_type: None,
        sparse: false,
        geometry: DiskValue {
            disk_type: 0,
            capacity_units: 4096,
            zone_size_units: 1024,
            unit_size_bytes: 4096,
            zone_count: 4,
            status: HwStatus::Init as i32,
            device_path: "/opt/crowdb/data/disks/original.img".into(),
        },
        removed: false,
    }
}

pub fn key(record: &DiskStorageRecord) -> DiskKey {
    DiskKey {
        rack_id: record.rack_id,
        node_id: record.node_id,
        disk_group_id: record.disk_group_id,
        disk_id: record.disk_id,
    }
}
