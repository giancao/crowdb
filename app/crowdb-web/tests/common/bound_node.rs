// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(dead_code)]

use super::memory_kv::TestKvCluster;
use crowdb_console_shared::{
    config::{NodeEntry, RackEntry, ServerEntry},
    deployment::{
        registry::{NodeRecord, NodeRegistry, NODES_KEY},
        PreparedBootstrap, CLUSTER_KEY,
    },
    ConsoleConfig,
};
use crowdb_paxos_kv_client::{ClientConfig, HardwareClient, PaxosKvClient};
use crowdb_protocol::{
    common::{NodeValue, RackValue},
    diskdb::rpc::DiskGroupValue,
    mgmt::node::NodeBinding,
};
use crowdb_web::AppState;
use std::{path::Path, sync::Arc};

/// The console of node 1 in a published cluster whose Group 0 is in memory.
pub struct TestBoundNode {
    pub state: AppState,
    kv: Arc<PaxosKvClient>,
    _cluster: TestKvCluster,
}

impl TestBoundNode {
    /// `workspace` is the node's data root: the binding goes there and the
    /// console's runtime root is `workspace/console`. The racks, nodes and
    /// disk groups of `config` are published to Group 0.
    pub async fn start(config: ConsoleConfig, workspace: &Path) -> Self {
        let cluster = TestKvCluster::start().await;
        let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
            cluster.mgmt_endpoints.clone(),
        )));
        kv.seed_leader(0, 0, cluster.group0_leader_endpoint.clone());
        let mut member = ServerEntry::new("kv-1", &cluster.mgmt_endpoints[0]);
        member.node_id = Some(1);
        member.rpc_url = Some(cluster.group0_leader_endpoint.clone());
        let bootstrap = ConsoleConfig {
            servers: vec![member],
            racks: vec![RackEntry {
                id: 1,
                name: "local".into(),
            }],
            nodes: vec![NodeEntry {
                id: 1,
                rack_id: 1,
                host: "127.0.0.1".into(),
                ssh_port: 22,
                ssh_user: String::new(),
                ssh_credential_ref: None,
                ssh_key: None,
                ssh_password: None,
            }],
            ..Default::default()
        };
        let prepared = PreparedBootstrap::open(&workspace.join("prepared.json"), &bootstrap, &[1]).unwrap();
        kv.put(0, 0, CLUSTER_KEY, &serde_json::to_vec(&prepared).unwrap(), None)
            .await
            .unwrap();
        let registry = NodeRegistry {
            cluster_id: prepared.identity.cluster_id.clone(),
            nodes: vec![NodeRecord {
                discovery_id: "discovery-1".into(),
                node_id: 1,
                physical_host_id: "host-1".into(),
                rack_id: 1,
                host: "127.0.0.1".into(),
                web_port: 9090,
                kv_management_port: 10135,
                kv_rpc_port: 11135,
                ssh_port: 22,
                ssh_user: "crowdb".into(),
                operation_id: "admit-1".into(),
                host_key: None,
                confirmed: true,
                cancelled: false,
            }],
        };
        kv.put(0, 0, NODES_KEY, &serde_json::to_vec(&registry).unwrap(), None)
            .await
            .unwrap();
        publish_hardware(&HardwareClient::from_shared(kv.clone()), &config).await;
        std::fs::write(
            workspace.join("node-binding.json"),
            serde_json::to_vec(&NodeBinding {
                node_id: 1,
                bootstrap: prepared.identity,
                management_seeds: cluster.mgmt_endpoints.clone(),
            })
            .unwrap(),
        )
        .unwrap();
        std::fs::create_dir_all(workspace.join("console")).unwrap();
        let state = AppState::with_runtime_root(config, workspace.join("console"));
        *state.kv_client.write().await = Some(kv.clone());
        Self {
            state,
            kv,
            _cluster: cluster,
        }
    }

    /// A second console of the same node, as after a restart of the Web.
    pub async fn reopened(&self, config: ConsoleConfig) -> AppState {
        let state = AppState::with_runtime_root(config, self.state.runtime_root.as_ref().clone());
        *state.kv_client.write().await = Some(self.kv.clone());
        state
    }
}

async fn publish_hardware(hardware: &HardwareClient, config: &ConsoleConfig) {
    for rack in &config.racks {
        let node_ids = config
            .nodes
            .iter()
            .filter(|node| node.rack_id == rack.id)
            .map(|node| node.id)
            .collect();
        hardware
            .add_rack(
                rack.id,
                &RackValue {
                    node_ids,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    for node in &config.nodes {
        let disk_group_ids = config
            .disk_groups
            .iter()
            .filter(|group| group.node_id == node.id)
            .map(|group| group.id)
            .collect();
        hardware
            .add_node(
                node.rack_id,
                node.id,
                &NodeValue {
                    disk_group_ids,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    for group in &config.disk_groups {
        hardware
            .add_disk_group(group.rack_id, group.node_id, group.id, &DiskGroupValue::default())
            .await
            .unwrap();
    }
}
