// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Root retirement and Tree chunk deletion on the storage of a real cluster.
//!
//! A running Chunk-KV persists a Tree root when a partition is split or
//! transferred. The count balance of the fixture does both to the seeded
//! data, so every tree ends with more roots than this case's retention
//! override keeps. Nothing but the owners' periodic maintenance asks for
//! their retirement.

use super::native_context::TestNativeContext;
use crowdb_chunk_kv_client::{
    ChunkKvClient, ChunkKvRpcTransport, ClientConfig, Group0ChunkKvRangeCatalogSource,
};
use crowdb_chunkdb_client::{ChunkdbClient, ChunkdbRpcTransport};
use crowdb_paxos_kv_client::ServiceRegistryClient;
use crowdb_protocol::chunk_kv::OperationResult;
use crowdb_protocol::chunkdb::rpc::{ChunkType, ListChunksRequest};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

/// The management port a node's Chunk-KV serves `/metrics` on.
const CHUNK_KV_HTTP: u16 = 7400;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Collected {
    retired_tree_roots: u64,
    removed_tree_stages: u64,
}

/// The counters every owner reports, summed. A counter belongs to the
/// process that did the work, and no owner restarts in this case.
async fn collected(context: &TestNativeContext) -> Collected {
    let mut total = Collected::default();
    for address in &context.addresses {
        let metrics: serde_json::Value = context
            .http
            .get(format!("http://{address}:{CHUNK_KV_HTTP}/metrics"))
            .send()
            .await
            .unwrap_or_else(|error| panic!("Chunk-KV metrics of {address}: {error}"))
            .json()
            .await
            .unwrap();
        total.retired_tree_roots += metrics["retired_tree_roots"].as_u64().unwrap();
        total.removed_tree_stages += metrics["removed_tree_stages"].as_u64().unwrap();
    }
    total
}

/// Tree chunks by type and state, as `ChunkDB` lists them.
async fn tree_chunks(context: &TestNativeContext) -> BTreeMap<(i32, i32), usize> {
    let client = ChunkdbClient::new(
        ServiceRegistryClient::from_shared(context.kv.clone()),
        Arc::new(ChunkdbRpcTransport::new()),
    );
    let mut counts = BTreeMap::new();
    let mut start_token = None;
    loop {
        let listed = client
            .list_chunks(ListChunksRequest {
                start_token,
                max_keys: 1024,
                ..Default::default()
            })
            .await
            .unwrap();
        for chunk in &listed.chunks {
            if chunk.chunk_type == ChunkType::BtreePage as i32
                || chunk.chunk_type == ChunkType::PageIndex as i32
            {
                *counts.entry((chunk.chunk_type, chunk.state)).or_default() += 1;
            }
        }
        if listed.next_token.is_none() {
            return counts;
        }
        assert_ne!(listed.next_token, start_token, "chunk listing must advance");
        start_token = listed.next_token;
    }
}

#[tokio::test]
#[ignore = "requires normal three-node storage and a short root retention override"]
async fn maintenance_retires_old_roots_and_deletes_their_tree_chunks() {
    let context = TestNativeContext::connect().await;
    // Access services would seed catalog keys of their own; this case
    // supplies the data the balance splits and moves.
    super::native_storage::start_chunk_kv(&context).await;
    super::native_balance::settle(&context).await;

    // The override retires a root five seconds after its commit and the
    // owners look once a second; a split child also waits for its overlay to
    // leave the catalog. Poll the counters instead of counting on either.
    let started = Instant::now();
    let mut interval = tokio::time::interval(Duration::from_millis(500));
    let done = loop {
        interval.tick().await;
        let current = collected(&context).await;
        if current.retired_tree_roots > 0 && current.removed_tree_stages > 0 {
            break current;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "maintenance retired no root or removed no stage: {current:?}, chunks={:?}",
            tree_chunks(&context).await
        );
    };
    // A removed stage is a chunk whose deletion `ChunkDB` acknowledged to the
    // Tree. The listing is printed as a second view of it and not asserted:
    // how long a deleted chunk stays listed is up to the cleanup of `ChunkDB`.
    eprintln!(
        "[PHASE] native retention: {done:?} after {}ms, tree chunks by (type, state)={:?}",
        started.elapsed().as_millis(),
        tree_chunks(&context).await
    );

    // The roots that stayed still hold every record.
    let client = ChunkKvClient::new(
        ClientConfig::default(),
        Arc::new(Group0ChunkKvRangeCatalogSource::from_shared(context.kv.clone())),
        Arc::new(ChunkKvRpcTransport::new(64, 1, 2)),
    )
    .unwrap();
    for index in 0..512 {
        let response = client.get(super::native_load::key(index), None).await.unwrap();
        let OperationResult::Value(Some(record)) = response.result.unwrap() else {
            panic!("record {index} disappeared after root retirement");
        };
        assert_eq!(record.value, super::native_load::value(index), "record {index}");
    }
}
