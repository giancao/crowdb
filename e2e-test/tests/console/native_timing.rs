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

/// The ownership monitors and registrations carry the production timing, and
/// the storage services renew their registrations at the production period.
/// Returns the RPC endpoint of each `ChunkDB` instance.
async fn production_timing(context: &TestNativeContext) -> Vec<(u64, String)> {
    let registry = ServiceRegistryClient::from_shared(context.kv.clone());
    let chunkdb = registry.read_all_chunkdb_instances().await.unwrap();
    let diskdb = registry.read_all_diskdb_instances().await.unwrap();
    for (domain, rows) in [("chunkdb", &chunkdb), ("diskdb-ownership", &diskdb)] {
        let monitor = monitor(context, domain).await;
        assert_eq!(
            (monitor.suspect_after_ms, monitor.dead_after_ms),
            (20_000, 30_000),
            "{monitor:?}"
        );
        assert_eq!(rows.len(), 3, "{rows:?}");
        assert!(rows.iter().all(|(_, row)| row.ttl_ms == 20_000));
    }

    // Observe the production writers renewing their own registrations. TTL
    // and ownership policy are stored independently of the heartbeat period.
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let chunks = registry.read_all_chunkdb_instances().await.unwrap();
            let disks = registry.read_all_diskdb_instances().await.unwrap();
            let mut intervals = Vec::new();
            for (first, now) in [(&chunkdb, &chunks), (&diskdb, &disks)] {
                for (id, row) in first {
                    let current = &now.iter().find(|(current, _)| current == id).unwrap().1;
                    intervals.push(current.last_heartbeat_ms - row.last_heartbeat_ms);
                }
            }
            if intervals.iter().all(|dt| *dt > 0) {
                eprintln!("chunkdb and diskdb heartbeat deltas (ms) {intervals:?}");
                assert!(
                    intervals.iter().all(|dt| (8_000..=13_000).contains(dt)),
                    "{intervals:?}"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("all storage registrations renew");
    chunkdb
        .into_iter()
        .map(|(_, row)| (row.instance_id, row.rpc_endpoint))
        .collect()
}

/// The authoritative map is committed before the new server has installed
/// the range. Wait for that server to serve the exact pre-failure chunk.
async fn wait_until_served(
    transport: &crowdb_chunkdb_client::ChunkdbRpcTransport,
    address: &str,
    query: &crowdb_protocol::chunkdb::rpc::QueryChunkRequest,
    owner: u64,
) {
    use crowdb_chunkdb_client::ChunkdbClientError;
    let chunk = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match transport.send_query_chunk(address, query).await {
                Ok(response) => break response.chunk.expect("confirmed chunk exists on its new owner"),
                Err(ChunkdbClientError::NotMyRange(_)) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => panic!("query on new owner {owner} failed: {error}"),
            }
        }
    })
    .await
    .expect("new ChunkDB owner installed the assigned range");
    assert_eq!(chunk.id, query.chunk_id);
}

/// The paused node's `DiskIO` registration can expire during the ~30s `ChunkDB`
/// takeover; wait for all live `DiskIO` instances to renew under production
/// heartbeat timing before building a cold client topology.
async fn wait_for_live_diskio(registry: &ServiceRegistryClient, expected: usize) {
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if registry
                .read_all_diskio_instances()
                .await
                .is_ok_and(|instances| instances.len() == expected)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("unpaused DiskIO renews its live registration");
}

#[tokio::test]
#[ignore = "requires a fresh three-node storage deployment with production ownership timing"]
async fn production_chunk_owner_takeover_preserves_confirmed_bytes() {
    use bytes::Bytes;
    use crowdb_chunk_client::{ChunkIoClient, ChunkIoClientConfig, ChunkIoWriter, SmallWritePolicy};
    use crowdb_chunkdb_client::{ChunkdbClientError, ChunkdbRpcTransport};
    use crowdb_paxos_kv_client::ChunkHashSlotMapClient;
    use crowdb_protocol::{
        chunk_hash_slot::ChunkHashSlot,
        chunkdb::rpc::{ChunkType, DeleteChunkRequest, QueryChunkRequest},
    };

    let context = TestNativeContext::connect().await;
    super::native_storage::start_prerequisites(&context).await;
    let chunkdb = production_timing(&context).await;

    let io_config = |seeds: Vec<String>| ChunkIoClientConfig {
        management_seeds: seeds,
        diskio_connections_per_endpoint: 2,
        diskio_rpc_workers: 1,
        small_write: SmallWritePolicy {
            mirror_copies: 2,
            ..SmallWritePolicy::new(ChunkType::S3Shared)
        },
    };
    let io = ChunkIoClient::connect(io_config(context.management_seeds.clone()))
        .await
        .unwrap();
    let payload = Bytes::from((0..65536u32).map(|n| (n % 251) as u8).collect::<Vec<_>>());
    let mut writer = io
        .prepare_shared_object_write_for_key(payload.len(), b"ownership-failover")
        .await
        .unwrap();
    writer.on_data(payload.clone()).await.unwrap();
    let locations = writer.on_finish().await.unwrap();
    let id = locations[0].chunk_id.unwrap();
    let slot = ChunkHashSlot::for_chunk(&id);
    let maps = ChunkHashSlotMapClient::new(context.kv.clone());
    let old = maps.read_service().await.unwrap().owner(slot);
    let endpoint = |instance| chunkdb.iter().find(|(id, _)| *id == instance).unwrap().1.clone();
    let old_address = endpoint(old);
    let host = reqwest::Url::parse(&old_address).expect("registered ChunkDB RPC URL");
    let index = context
        .addresses
        .iter()
        .position(|ip| Some(ip.as_str()) == host.host_str())
        .expect("the registered owner is on an owned node");
    let survivors = context
        .management_seeds
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != index)
        .map(|(_, url)| url.clone())
        .collect::<Vec<_>>();
    let fresh_kv = std::sync::Arc::new(crowdb_paxos_kv_client::PaxosKvClient::new(
        crowdb_paxos_kv_client::ClientConfig::new(survivors.clone()),
    ));
    let fresh = ChunkHashSlotMapClient::new(fresh_kv.clone());
    let start = Instant::now();
    assert_eq!(crate::common::control::node("pause", index).await["Paused"], true);
    let new = tokio::time::timeout(Duration::from_secs(100), async {
        loop {
            if let Ok(map) = fresh.read_service().await {
                let owner = map.owner(slot);
                if owner != old {
                    break owner;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("healthy ChunkDB takes over the frozen owner's hash slot");
    let assigned = start.elapsed();
    let transport = ChunkdbRpcTransport::new();
    let query = QueryChunkRequest { chunk_id: Some(id) };
    wait_until_served(&transport, &endpoint(new), &query, new).await;
    let takeover = start.elapsed();

    assert_eq!(
        crate::common::control::node("unpause", index).await["Paused"],
        false
    );
    let delete = DeleteChunkRequest { chunk_id: Some(id) };
    let rejected = transport.send_delete_chunk(&old_address, &delete).await;
    assert!(
        matches!(rejected, Err(ChunkdbClientError::NotMyRange(_))),
        "{rejected:?}"
    );
    wait_for_live_diskio(&ServiceRegistryClient::from_shared(fresh_kv), 3).await;
    let cold = ChunkIoClient::connect(io_config(survivors)).await.unwrap();
    assert_eq!(
        cold.read_object(&locations).await.unwrap().concat(),
        payload.as_ref()
    );
    assert_eq!(fresh.read_service().await.unwrap().owner(slot), new);
    eprintln!(
        "chunk={id:?} slot={slot:?} old_owner={old} new_owner={new} assigned_ms={} takeover_ms={} confirmed_bytes={}",
        assigned.as_millis(),
        takeover.as_millis(),
        payload.len()
    );
}
