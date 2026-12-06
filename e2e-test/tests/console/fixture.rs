// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient, ServiceRegistryClient};

pub(super) struct TestKvCluster {
    pub mgmt_endpoints: Vec<String>,
    pub group0_leader_endpoint: String,
}

impl TestKvCluster {
    pub async fn start() -> Self {
        Self::from_addresses(crate::common::management::addresses(3)).await
    }

    pub(super) async fn from_addresses(addresses: Vec<String>) -> Self {
        assert_eq!(addresses.len(), 3);
        let mgmt_endpoints = addresses
            .iter()
            .map(|address| crate::common::management::origin(address))
            .collect::<Vec<_>>();
        let topology = crate::common::management::wait_for_leader(
            &crate::common::management::client(),
            &mgmt_endpoints[0],
        )
        .await;
        let group = topology["stores"][0]["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|group| group["group_id"] == 0)
            .unwrap();
        let leader = usize::try_from(group["leader_id"].as_u64().unwrap()).unwrap();
        assert!((1..=3).contains(&leader));
        let leader = Self::agreed_leader(&mgmt_endpoints, leader).await;
        Self {
            group0_leader_endpoint: format!("{}:7001", addresses[leader - 1]),
            mgmt_endpoints,
        }
    }

    /// The leader of Group 0 once every voter reports it ready under the
    /// same leader and term. One voter that names a leader may be ahead of
    /// an election the others have not finished.
    async fn agreed_leader(mgmt_endpoints: &[String], first: usize) -> usize {
        let http = crate::common::management::client();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut seen = Vec::new();
        loop {
            seen.clear();
            for origin in mgmt_endpoints {
                let reply = http
                    .get(format!("{origin}/stores/0/groups/0/ready"))
                    .send()
                    .await
                    .unwrap();
                let ready: serde_json::Value = reply.json().await.unwrap();
                seen.push((
                    ready["ready"] == true,
                    ready["leader_id"].as_u64(),
                    ready["term"].as_u64(),
                ));
            }
            if seen.iter().all(|voter| voter.0 && *voter == seen[0]) {
                return seen[0]
                    .1
                    .and_then(|leader| usize::try_from(leader).ok())
                    .unwrap_or(first);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "Group 0 voters do not agree on a ready leader: {seen:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    pub fn make_service_registry_client(&self) -> ServiceRegistryClient {
        let client = PaxosKvClient::new(ClientConfig::new(self.mgmt_endpoints.clone()));
        client.seed_leader(0, 0, self.group0_leader_endpoint.clone());
        ServiceRegistryClient::new(client)
    }
}

/// Group 0 on the three voters of the node Web fixture, and the Web of its console node.
pub(super) async fn node_web_kv() -> (TestKvCluster, String) {
    let addresses = crate::common::management::addresses(4);
    let web = format!(
        "http://{}:{}",
        addresses[3],
        crowdb_protocol::port::ports::WEB_BASE
    );
    (TestKvCluster::from_addresses(addresses[..3].to_vec()).await, web)
}
