// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    context_through, group_on, index_of, put, ready_of, request, setup, wait_for_installed_members, GROUP,
    STORE,
};
use crate::common::control;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_paxos_kv_client::membership_ops::submission;
use crowdb_paxos_kv_client::{ClientConfig, GetOutcome, PaxosKvClient, PaxosKvRpcTransport, ReadMode};
use crowdb_protocol::kv_membership::{GroupOperationKind, GroupOperationState};
use reqwest::Method;
use serde_json::json;
use std::time::{Duration, Instant};

async fn old_leader(servers: &[ServerClient]) -> (u64, u64) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            for (node, server) in (1u64..).zip(servers) {
                let (_, status) = group_on(server).await;
                if status.local_replica.role == "leader" {
                    return (node, status.local_replica_id);
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("one of the three voters leads")
}

async fn partition_and_probe(old: u64, endpoint: &str, kv: &PaxosKvClient) {
    let raw = PaxosKvRpcTransport::new();
    let read = |seq| raw.send_get(endpoint, b"witness", seq, 0, GROUP, ReadMode::Linearizable, 0);
    let original = read(1).await.unwrap();
    assert!(
        original.ok && original.value.as_ref() == b"before",
        "{original:?}"
    );

    assert_eq!(
        control::node("partition-voter", index_of(old)).await["partitioned"],
        index_of(old)
    );
    let lone_write = tokio::time::timeout(
        Duration::from_secs(3),
        raw.send_put(endpoint, b"minority-only", b"X", 9977, 1, 2, 0, GROUP),
    );
    let ((), rejected) = tokio::join!(put(kv, b"witness", b"after"), lone_write);
    assert!(
        !matches!(rejected, Ok(Ok(response)) if response.ok),
        "the minority acknowledged a write"
    );

    // The host still reaches the old server after the majority acknowledges
    // the new value. A direct read cannot be silently rerouted by the client.
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut refused = false;
    let mut seq = 2;
    while Instant::now() < deadline && !refused {
        seq += 1;
        if let Ok(Ok(reply)) = tokio::time::timeout(Duration::from_secs(2), read(seq)).await {
            assert!(
                !reply.ok && !reply.not_found,
                "the isolated endpoint served a read: {reply:?}"
            );
            refused = true;
        }
    }
    assert!(
        refused,
        "the reachable old endpoint explicitly rejects a lease read"
    );
}

#[tokio::test]
#[ignore = "requires the owned release nodes and their private network namespaces"]
async fn the_isolated_leader_loses_its_lease_and_is_removed() {
    let (http, base, ips) = setup(3);
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    request(
        &http,
        &base,
        Method::POST,
        "/api/stores",
        json!({"store_id":STORE,"nodes":[1,2,3]}),
        201,
    )
    .await;
    request(
        &http,
        &base,
        Method::POST,
        "/api/stores/7/groups",
        json!({"group_id":GROUP,"replica_id":1,"nodes":[1,2,3]}),
        201,
    )
    .await;
    let (old, id) = old_leader(&servers).await;
    let peers: Vec<_> = (1..=3).filter(|n| *n != old).collect();
    let ctx = context_through(&ips, &peers);
    let kv = PaxosKvClient::new(ClientConfig::new(
        peers
            .iter()
            .map(|n| format!("http://{}:7000", ips[index_of(*n)]))
            .collect(),
    ));
    put(&kv, b"witness", b"before").await;
    let before = ready_of(&ctx, STORE, GROUP).await;
    let endpoint = &before
        .members
        .iter()
        .find(|m| m.replica_id == id)
        .unwrap()
        .endpoint;
    partition_and_probe(old, endpoint, &kv).await;
    let ops = ctx.membership_ops();
    let op = submission::submit(
        &ops,
        STORE,
        GROUP,
        GroupOperationKind::RemoveReplica {
            replica_id: id,
            unreachable: true,
        },
    )
    .await
    .unwrap();
    let ended = tokio::time::timeout(
        Duration::from_secs(35),
        submission::follow(&ops, STORE, GROUP, op.id, Duration::from_millis(80), |_| {}),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    let ready = ready_of(&ctx, STORE, GROUP).await;
    assert_eq!(ready.epoch, before.epoch + 1);
    assert_eq!(
        ready.members,
        before
            .members
            .into_iter()
            .filter(|m| m.replica_id != id)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        control::node("rejoin-voter", index_of(old)).await["rejoined"],
        index_of(old)
    );
    wait_for_installed_members(&servers, GROUP, &ready).await;
    assert!(
        matches!(kv.get(STORE,GROUP,b"witness",ReadMode::Linearizable,None).await.unwrap(), GetOutcome::Found {value,..} if value.as_ref() == b"after")
    );
    assert!(matches!(
        kv.get(STORE, GROUP, b"minority-only", ReadMode::Linearizable, None)
            .await
            .unwrap(),
        GetOutcome::NotFound
    ));
}
