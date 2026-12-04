// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Requests with explicit HTTP framing against the running Access listeners.

use bytes::Bytes;
use crowdb_chunkdb_client::ChunkdbRpcTransport;
use crowdb_protocol::chunkdb::rpc::{ChunkState, ChunkType, ListChunksRequest};
use reqwest::RequestBuilder;
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub async fn live(kind: ChunkType) -> BTreeSet<(u64, u64)> {
    let address = format!("{}:7302", super::management::fixture_addresses()[4]);
    ChunkdbRpcTransport::new()
        .send_list_chunks(
            &address,
            &ListChunksRequest {
                max_keys: 1024,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .chunks
        .into_iter()
        .filter(|c| c.chunk_type == kind as i32 && c.state != ChunkState::Deleted as i32)
        .map(|c| {
            let id = c.id.unwrap();
            (id.high, id.low)
        })
        .collect()
}

pub async fn expect_live(kind: ChunkType, expected: &BTreeSet<(u64, u64)>) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if &live(kind).await == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("discarded chunks still live");
}

pub async fn open_http1(request: RequestBuilder, framing: &str) -> TcpStream {
    let request = request.build().unwrap();
    let url = request.url();
    let address = format!(
        "{}:{}",
        url.host_str().unwrap(),
        url.port_or_known_default().unwrap()
    );
    let mut stream = TcpStream::connect(&address).await.unwrap();
    let mut target = url.path().to_owned();
    if let Some(query) = url.query() {
        target.push('?');
        target.push_str(query);
    }
    let mut head = format!(
        "{} {target} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n",
        request.method()
    );
    for (name, value) in request.headers() {
        if name != "host" {
            head.push_str(name.as_str());
            head.push_str(": ");
            head.push_str(value.to_str().unwrap());
            head.push_str("\r\n");
        }
    }
    head.push_str(framing);
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    stream
}

pub async fn crash_during_body(put: RequestBuilder, kind: ChunkType) {
    let previous = live(kind).await;
    let mut connection = open_http1(put, "Transfer-Encoding: chunked\r\n").await;
    let address = connection.peer_addr().unwrap();
    connection.write_all(b"100000\r\n").await.unwrap();
    connection.write_all(&vec![0x55; 1 << 20]).await.unwrap();
    connection.write_all(b"\r\n").await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while live(kind).await == previous {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no allocation before the Access crash");
    super::control::node("kill", 12).await;
    drop(connection);
    super::control::node("start", 12).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while TcpStream::connect(address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("restarted listener unavailable");
}

pub async fn admits_length(request: RequestBuilder, length: u64) -> u16 {
    let framing = format!("Content-Length: {length}\r\nExpect: 100-continue\r\n");
    let mut stream = open_http1(request, &framing).await;
    let mut status = [0_u8; 12];
    tokio::time::timeout(Duration::from_secs(15), stream.read_exact(&mut status))
        .await
        .unwrap()
        .unwrap();
    std::str::from_utf8(&status[9..]).unwrap().parse().unwrap()
}

pub async fn http1(request: RequestBuilder, framing: &str, body: &[u8]) -> Option<u16> {
    let mut stream = open_http1(request, framing).await;
    stream.write_all(body).await.unwrap();
    // An invalid/truncated body can make the listener close without a response.
    if framing.contains("Content-Length:") && !body.is_empty()
        || framing.contains("Transfer-Encoding") && !body.ends_with(b"\r\n\r\n")
    {
        stream.shutdown().await.unwrap();
    }
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8_lossy(&response)
        .split_whitespace()
        .nth(1)
        .and_then(|n| n.parse().ok())
}

pub async fn http2(request: RequestBuilder, reset: bool, kind: ChunkType) -> Option<u16> {
    let request = request.build().unwrap();
    let url = request.url();
    let address = format!(
        "{}:{}",
        url.host_str().unwrap(),
        url.port_or_known_default().unwrap()
    );
    let socket = TcpStream::connect(address).await.unwrap();
    let (mut client, connection) = h2::client::handshake(socket).await.unwrap();
    let connection = tokio::spawn(connection);
    let mut head = http::Request::builder()
        .method(request.method())
        .uri(url.as_str());
    for (name, value) in request.headers() {
        if name != "host" {
            head = head.header(name, value);
        }
    }
    let request = head.header("trailer", "content-md5").body(()).unwrap();
    let before = live(kind).await;
    let (response, mut stream) = client.send_request(request, false).unwrap();
    stream.send_data(Bytes::from_static(b"abc"), false).unwrap();
    let status = if reset {
        tokio::time::timeout(Duration::from_secs(10), async {
            while live(kind).await == before {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("listener never admitted the stream");
        stream.send_reset(h2::Reason::CANCEL);
        let _ = response.await;
        expect_live(kind, &before).await;
        None
    } else {
        let mut trailers = http::HeaderMap::new();
        trailers.insert(
            "content-md5",
            http::HeaderValue::from_static("kAFQmDzST7DWlj99KOF/cg=="),
        );
        stream.send_trailers(trailers).unwrap();
        Some(response.await.unwrap().status().as_u16())
    };
    connection.abort();
    status
}

pub async fn framing(put: impl Fn(&str) -> RequestBuilder, kind: ChunkType) {
    let chunked = "Transfer-Encoding: chunked\r\nTrailer: content-md5\r\n";
    let baseline = live(kind).await;
    for (name, framing, body) in [
        ("missing-terminal", chunked, b"3\r\nabc\r\n".as_slice()),
        ("short-length", "Content-Length: 32\r\n", b"abc"),
        ("missing-trailer", chunked, b"3\r\nabc\r\n0\r\n\r\n"),
        (
            "bad-trailer",
            chunked,
            b"3\r\nabc\r\n0\r\ncontent-md5: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n",
        ),
        (
            "short-trailer",
            chunked,
            b"3\r\nabc\r\n0\r\ncontent-md5: kAFQmDzST7DWlj99KOF/cg==\r\n",
        ),
    ] {
        let status = http1(put(name), framing, body).await;
        assert!(status.map_or(true, |code| code >= 400), "{name}: {status:?}");
        expect_live(kind, &baseline).await;
    }
    http2(put("reset"), true, kind).await;
    assert_eq!(
        http1(
            put("chunked"),
            chunked,
            b"3\r\nabc\r\n0\r\ncontent-md5: kAFQmDzST7DWlj99KOF/cg==\r\n\r\n"
        )
        .await,
        Some(200)
    );
    assert_eq!(http2(put("end-stream"), false, kind).await, Some(200));
    assert_eq!(live(kind).await.difference(&baseline).count(), 2);
}
