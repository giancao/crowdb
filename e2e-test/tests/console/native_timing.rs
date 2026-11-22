// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::native_context::TestNativeContext;
use crowdb_paxos_kv_client::{GetOutcome, ReadMode, ServiceRegistryClient};
use crowdb_protocol::chunk_kv::DomainMonitorDescriptor;
use crowdb_protocol::key::{DomainMonitorKey, TextKey};
use std::time::{Duration, Instant};

async fn monitor(context: &TestNativeContext, domain: &str) -> DomainMonitorDescriptor {
    let key = DomainMonitorKey {
        domain: domain.into(),
    }
    .to_path();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let GetOutcome::Found { value, .. } = context
            .kv
            .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
            .await
            .unwrap()
        {
            return serde_json::from_slice(&value).unwrap();
        }
        assert!(Instant::now() < deadline, "{domain} has no monitor descriptor");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
#[ignore = "requires three owned release nodes whose containers carry the test overrides"]
async fn storage_services_take_the_timing_their_node_overrides() {
    let context = TestNativeContext::connect().await;
    super::native_storage::start_prerequisites(&context).await;
    for domain in ["diskdb-ownership", "chunkdb"] {
        let monitor = monitor(&context, domain).await;
        assert_eq!(
            (monitor.suspect_after_ms, monitor.dead_after_ms),
            (10_000, 15_000),
            "{domain} did not start with the override of its node: {monitor:?}"
        );
    }
    let registry = ServiceRegistryClient::from_shared(context.kv.clone());
    for (kind, instances) in [
        ("diskdb", registry.read_all_diskdb_instances().await.unwrap()),
        ("chunkdb", registry.read_all_chunkdb_instances().await.unwrap()),
    ] {
        assert_eq!(instances.len(), 3, "{kind}: {instances:?}");
        for (_, instance) in &instances {
            assert_eq!(
                instance.ttl_ms, 10_000,
                "{kind} did not start with the override of its node: {instance:?}"
            );
        }
    }
}
