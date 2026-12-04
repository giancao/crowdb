// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::Bytes;
use crowdb_access_dataset::{DatasetIdentity, DatasetUploads, NamespacePath, OperationId};
use crowdb_protocol::chunkdb::rpc::{ChunkType, QueryChunkRequest, Strip};
use crowdb_sdk_native::{dataset::DatasetClient, ClientRuntime, RuntimeConfig};
use md5::{Digest, Md5};
use reqwest::{Client, RequestBuilder};
use serde_json::{json, Value};
use std::time::Duration;

async fn response(request: RequestBuilder, expected: u16) -> Value {
    let response = request.bearer_auth("token").send().await.unwrap();
    let status = response.status().as_u16();
    let body = response.bytes().await.unwrap();
    assert_eq!(status, expected, "{}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).unwrap()
}

async fn verify(client: &DatasetClient, id: OperationId, count: usize, kind: ChunkType, md5: [u8; 16]) {
    let kv = crowdb_paxos_kv_client::PaxosKvClient::new(crowdb_paxos_kv_client::ClientConfig::new(
        crate::common::management::addresses(13)[..3]
            .iter()
            .map(|ip| crate::common::management::origin(ip))
            .collect(),
    ));
    let chunkdb = crowdb_chunkdb_client::ChunkdbClient::new(
        crowdb_paxos_kv_client::ServiceRegistryClient::new(kv),
        std::sync::Arc::new(crowdb_chunkdb_client::ChunkdbRpcTransport::new()),
    );
    let key = DatasetUploads::location(client.identity(), id).unwrap();
    Box::pin(client.control(
        crowdb_sdk_native::OperationContext::new(
            std::num::NonZeroU64::MIN,
            std::time::Instant::now() + Duration::from_secs(180),
        ),
        |scope| async move {
            let upload = scope.uploads.get(&key).await?;
            assert_eq!(upload.parts.len(), count);
            let locs = &upload.parts[0].locations;
            if count == 1 {
                assert!(locs.len() >= 2);
            }
            for loc in locs {
                assert_eq!(loc.chunk_id.unwrap().high >> 56, kind as u64);
            }
            if count == 2 {
                assert_eq!(
                    upload.parts[1].locations[0].chunk_id.unwrap().high >> 56,
                    ChunkType::DatasetShared as u64
                );
            }
            let mut offset = 0;
            for loc in locs {
                let chunk = chunkdb
                    .query_chunk(QueryChunkRequest {
                        chunk_id: loc.chunk_id,
                    })
                    .await
                    .unwrap()
                    .chunk
                    .unwrap();
                assert_eq!(chunk.chunk_type, kind as i32);
                assert_eq!(chunk.bitmap_unit_bytes, 0);
                assert_eq!(loc.logical_offset, offset);
                assert_eq!(loc.padding_length, 0);
                offset += loc.logical_length;
                for strip in &chunk.strips {
                    let Some(Strip::EcStrip(ec)) = &strip.strip else {
                        panic!("expected EC layout")
                    };
                    assert_eq!((ec.data_num, ec.code_num), (4, 2));
                    assert!(strip.usage_bitmap.is_empty());
                }
            }
            println!(
                "Dataset upload bytes={} parts={} first_part_locations={} type={kind:?}",
                upload.length,
                count,
                locs.len()
            );
            for part in upload.parts {
                let mut read = scope.uploads.read_part_stream(&key, part.index).await?;
                while read.next().await?.is_some() {}
                assert_eq!(read.verified_digest(), Some((part.length, part.md5)));
            }
            assert_eq!(upload.md5, md5);
            if count == 1 {
                let retired = scope.uploads.abort(&key).await?;
                assert!(retired.cleanup_complete);
                assert!(retired.parts.is_empty());
            }
            Ok(())
        },
    ))
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires the file-backed Dataset HTTP and Chunk-KV services"]
async fn direct_and_retried_part_use_the_active_ec_layout() {
    let addresses = crate::common::management::addresses(13);
    let runtime = ClientRuntime::connect(RuntimeConfig::new(
        addresses[..3]
            .iter()
            .map(|ip| crate::common::management::origin(ip))
            .collect(),
    ))
    .await
    .unwrap();
    let identity = DatasetIdentity::new(NamespacePath::root(), "streaming").unwrap();
    let mut large = crowdb_access_dataset::ChunkPayloadStorage::large_policy(4, 2, 1 << 20);
    std::sync::Arc::make_mut(&mut large.client).max_chunk_size = 16 << 20;
    let mut shared = crowdb_chunk_client::SmallWritePolicy::new(ChunkType::DatasetShared);
    shared.max_batch_bytes = shared.object_limit;
    let native = DatasetClient::with_write_policies(&runtime, identity, &shared, large, 0.9).unwrap();
    let client = Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .unwrap();
    let root = format!(
        "{}/api/dataset/v2/namespaces/dataset-ns/datasets/streaming",
        super::endpoint()
    );
    response(client.put(&root), 200).await;
    for mib in [32_u32, 200] {
        let id = OperationId::random();
        let page = Bytes::from(vec![0x5a; 1 << 20]);
        let mut hash = Md5::new();
        for _ in 0..mib {
            hash.update(&page);
        }
        let digest: [u8; 16] = hash.finalize().into();
        let stream = futures::stream::iter((0..mib).map(move |_| Ok::<_, std::io::Error>(page.clone())));
        let mut request = client
            .put(format!("{root}/uploads/{id}"))
            .header("content-type", "application/octet-stream")
            .body(reqwest::Body::wrap_stream(stream));
        if mib == 32 {
            request = request
                .header("content-length", u64::from(mib) << 20)
                .header("content-md5", STANDARD.encode(digest));
        }
        let receipt = response(request.header("x-crowdb-size-hint", u64::from(mib) << 19), 200).await;
        assert_eq!(receipt["state"], "complete");
        assert_eq!(receipt["length"], (u64::from(mib) << 20).to_string());
        verify(&native, id, 1, ChunkType::DatasetDedicated, digest).await;
    }
    let id = OperationId::random();
    let size = 5 << 20;
    let first = Bytes::from(vec![0x77; size]);
    let url = format!("{root}/uploads/{id}");
    response(
        client.post(format!("{root}/uploads")).json(&json!({
            "id":id.to_string(), "length":(size+1).to_string(), "part_size":size
        })),
        200,
    )
    .await;
    let part = |index, data: Bytes| {
        client
            .put(format!("{url}/parts/{index}"))
            .header("content-type", "application/octet-stream")
            .body(data)
    };
    let accepted = response(part(0, first.clone()), 200).await;
    let last = Bytes::from_static(b"z");
    response(
        part(1, last.clone()).header("content-md5", STANDARD.encode([0; 16])),
        400,
    )
    .await;
    let current = response(client.get(&url), 200).await;
    assert_eq!(current["parts"], json!([accepted]));
    response(part(1, last.clone()), 200).await;
    response(client.post(format!("{url}/complete")), 200).await;
    let mut digest = Md5::new();
    digest.update(first);
    digest.update(last);
    verify(
        &native,
        id,
        2,
        ChunkType::DatasetDedicated,
        digest.finalize().into(),
    )
    .await;
    native_direct(&native).await;
    runtime.shutdown().await.unwrap();
}

async fn native_direct(native: &DatasetClient) {
    for mib in [32_u64, 200] {
        let id = OperationId::random();
        let buffer = Bytes::from(vec![0x9b; 1 << 20]);
        let mut digest = Md5::new();
        for _ in 0..mib {
            digest.update(&buffer);
        }
        let expected: [u8; 16] = digest.finalize().into();
        native
            .upload_direct(
                crowdb_sdk_native::OperationContext::new(
                    std::num::NonZeroU64::MIN,
                    std::time::Instant::now() + Duration::from_secs(180),
                ),
                id,
                (mib == 32).then_some(mib << 20),
                Some(mib << 19),
                None,
                futures::stream::iter((0..mib).map(|_| Ok(buffer.clone()))),
                u64::MAX,
            )
            .await
            .unwrap();
        verify(native, id, 1, ChunkType::DatasetDedicated, expected).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned release Dataset HTTP stack"]
async fn wire_and_session_lengths_select_independent_writers() {
    use crate::common::upload_http::{expect_live, framing, http1, live};
    let client = Client::new();
    let root = format!(
        "{}/api/dataset/v2/namespaces/dataset-ns/datasets/frames",
        super::endpoint()
    );
    response(client.put(&root), 200).await;
    let url = |name: &str| format!("{root}/uploads/{:x}", Md5::digest(name.as_bytes()));
    let put = |name: &str| {
        client
            .put(url(name))
            .bearer_auth("token")
            .header("content-type", "application/octet-stream")
    };
    let kind = ChunkType::DatasetDedicated;
    framing(put, kind).await;
    for name in [
        "missing-terminal",
        "short-length",
        "bad-trailer",
        "short-trailer",
        "missing-trailer",
        "reset",
    ] {
        response(client.get(url(name)), 404).await;
    }
    for name in ["chunked", "end-stream"] {
        let receipt = response(client.get(url(name)), 200).await;
        assert_eq!(receipt["length"], "3");
        assert_eq!(receipt["state"], "complete");
    }
    assert_eq!(http1(put("empty"), "", b"").await, Some(400));
    for (n, dedicated) in [(3_774_873, false), (3_774_874, true), (3_774_875, true)] {
        let before = live(kind).await;
        response(put(&n.to_string()).body(vec![0x33; n]), 200).await;
        assert_eq!(
            live(kind).await.difference(&before).count(),
            usize::from(dedicated)
        );
    }
    let id = OperationId::random();
    let url = format!("{root}/uploads/{id}");
    response(
        client.post(format!("{root}/uploads")).json(&json!({
            "id": id.to_string(), "length": "1", "part_size": 1
        })),
        200,
    )
    .await;
    let part = || {
        client
            .put(format!("{url}/parts/0"))
            .bearer_auth("token")
            .header("content-type", "application/octet-stream")
    };
    let previous = live(kind).await;
    for data in [b"2\r\nab\r\n0\r\n\r\n".as_slice(), b"0\r\n\r\n", b"1\r\na\r\n"] {
        let code = http1(part(), "Transfer-Encoding: chunked\r\n", data).await;
        assert!(code.map_or(true, |s| s >= 400));
        expect_live(kind, &previous).await;
    }
    assert_eq!(
        http1(part(), "Transfer-Encoding: chunked\r\n", b"1\r\nz\r\n0\r\n\r\n").await,
        Some(200)
    );
    let accepted = live(kind).await;
    assert_eq!(accepted.difference(&previous).count(), 1);
    assert_eq!(
        http1(part(), "Transfer-Encoding: chunked\r\n", b"1\r\nz\r\n0\r\n\r\n").await,
        Some(200)
    );
    expect_live(kind, &accepted).await;
    assert_eq!(
        response(client.post(format!("{url}/complete")), 200).await["length"],
        "1"
    );

    crate::common::upload_http::crash_during_body(put("crash"), kind).await;
    let crash = format!("{root}/uploads/{:x}", Md5::digest(b"crash"));
    response(client.get(&crash), 404).await;
    let receipt = response(put("crash").body("retry"), 200).await;
    assert_eq!(receipt["length"], "5");
    assert_eq!(response(client.get(&crash), 200).await, receipt);
}
