// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::upload_http::{admits_length, expect_live, framing, http1, live};
use bytes::Bytes;
use crowdb_protocol::chunkdb::rpc::ChunkType;
use futures::StreamExt;
use reqwest::{Body, Method, RequestBuilder, Response};

fn stream(length: usize) -> Body {
    let block = Bytes::from(vec![0x5a; (1 << 20).min(length)]);
    Body::wrap_stream(futures::stream::iter((0..length).step_by(1 << 20).map(
        move |offset| Ok::<_, std::io::Error>(block.slice(..(length - offset).min(block.len()))),
    )))
}

async fn ok(request: RequestBuilder) -> Response {
    let response = request.send().await.unwrap();
    let url = response.url().clone();
    assert_eq!(response.status(), 200, "{url} {}", response.text().await.unwrap());
    response
}

async fn verify_read(request: RequestBuilder, length: usize) {
    let mut actual = 0;
    let mut body = ok(request).await.bytes_stream();
    while let Some(frame) = body.next().await {
        let frame = frame.unwrap();
        assert!(frame.iter().all(|byte| *byte == 0x5a));
        actual += frame.len();
    }
    assert_eq!(actual, length);
}

pub async fn contract(
    request: impl Fn(Method, &str, &str, Body) -> RequestBuilder,
    kind: ChunkType,
    threshold: usize,
) {
    let empty = || Body::from(Vec::new());
    let get = |key| request(Method::GET, key, "", empty());
    framing(|name| request(Method::PUT, name, "", empty()), kind).await;
    for name in [
        "missing-terminal",
        "short-length",
        "bad-trailer",
        "short-trailer",
        "missing-trailer",
        "reset",
    ] {
        assert_eq!(get(name).send().await.unwrap().status(), 404, "{name}");
    }
    for name in ["chunked", "end-stream"] {
        assert_eq!(ok(get(name)).await.bytes().await.unwrap(), b"abc".as_slice());
    }
    assert_eq!(
        http1(request(Method::PUT, "empty", "", empty()), "", b"").await,
        Some(200)
    );
    assert!(ok(get("empty")).await.bytes().await.unwrap().is_empty());
    for (name, n, known) in [
        ("below", threshold - 1, true),
        ("at", threshold, true),
        ("above", threshold + 1, true),
        ("32m", 32 << 20, true),
        ("200m", 200 << 20, false),
    ] {
        let previous = live(kind).await;
        let mut put = request(Method::PUT, name, "", stream(n));
        if known {
            put = put.header("content-length", n);
        }
        ok(put).await;
        verify_read(get(name), n).await;
        let after = live(kind).await;
        assert_eq!(after.len() > previous.len(), n >= threshold || !known, "{name}");
    }
    let before = live(kind).await;
    let failed = request(Method::PUT, "wrong-md5", "", stream(32 << 20))
        .header("content-md5", "AAAAAAAAAAAAAAAAAAAAAA==")
        .send()
        .await
        .unwrap();
    assert!(failed.status().is_client_error());
    assert_eq!(get("wrong-md5").send().await.unwrap().status(), 404);
    expect_live(kind, &before).await;

    multipart(&request, kind).await;
    super::upload_http::crash_during_body(request(Method::PUT, "crash", "", empty()), kind).await;
    assert_eq!(get("crash").send().await.unwrap().status(), 404);
    ok(request(Method::PUT, "crash", "", Body::from("retry"))).await;
    assert_eq!(ok(get("crash")).await.bytes().await.unwrap(), b"retry".as_slice());
}

async fn multipart(request: impl Fn(Method, &str, &str, Body) -> RequestBuilder, kind: ChunkType) {
    let empty = || Body::from(Vec::new());
    let object = "multipart";
    let xml = ok(request(Method::POST, object, "uploads=", empty()))
        .await
        .text()
        .await
        .unwrap();
    let upload = xml
        .split_once("<UploadId>")
        .unwrap()
        .1
        .split_once("</UploadId>")
        .unwrap()
        .0;
    let session = format!("uploadId={upload}");
    let first = format!("partNumber=1&{session}");
    let last = format!("partNumber=10000&{session}");
    let etag = |r: Response| r.headers()["etag"].to_str().unwrap().to_owned();
    let short = etag(ok(request(Method::PUT, object, &first, stream(1))).await);
    let tail = etag(ok(request(Method::PUT, object, &last, stream(1))).await);
    let complete = |first_etag: &str| {
        let xml = format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{first_etag}</ETag></Part><Part><PartNumber>10000</PartNumber><ETag>{tail}</ETag></Part></CompleteMultipartUpload>");
        request(Method::POST, object, &session, Body::from(xml))
    };
    assert!(complete(&short).send().await.unwrap().status().is_client_error());
    let previous = live(kind).await;
    let retry = request(Method::PUT, object, &last, stream(1))
        .header("content-md5", "AAAAAAAAAAAAAAAAAAAAAA==")
        .send()
        .await
        .unwrap();
    assert!(retry.status().is_client_error());
    expect_live(kind, &previous).await;
    let listed = ok(request(Method::GET, object, &session, empty()))
        .await
        .text()
        .await
        .unwrap();
    assert!(listed.contains("<PartNumber>10000</PartNumber>") && listed.contains(tail.trim_matches('"')));
    for n in [(1 << 30) + 1, 5 << 30] {
        assert_eq!(
            admits_length(request(Method::PUT, object, &first, empty()), n).await,
            100
        );
        expect_live(kind, &previous).await;
    }
    assert!(admits_length(request(Method::PUT, object, &first, empty()), (5 << 30) + 1).await >= 400);
    let maximum = 5_usize << 30;
    let maximum_etag = etag(
        ok(request(Method::PUT, object, &first, stream(maximum)).header("content-length", maximum)).await,
    );
    let accepted = live(kind).await;
    let excessive = request(Method::PUT, object, &first, stream(maximum + 1))
        .send()
        .await
        .unwrap();
    assert_eq!(excessive.status(), 400);
    let rejection = excessive.text().await.unwrap();
    assert!(rejection.contains("<Code>EntityTooLarge</Code>"), "{rejection}");
    expect_live(kind, &accepted).await;
    let listed = ok(request(Method::GET, object, &session, empty()))
        .await
        .text()
        .await
        .unwrap();
    assert!(
        listed.contains(maximum_etag.trim_matches('"'))
            && listed.contains(&format!("<Size>{maximum}</Size>"))
    );
    let full = etag(ok(request(Method::PUT, object, &first, stream(5 << 20))).await);
    let completed = ok(complete(&full)).await.text().await.unwrap();
    assert!(
        completed.contains("</CompleteMultipartUploadResult>"),
        "{completed}"
    );
    verify_read(request(Method::GET, object, "", empty()), (5 << 20) + 1).await;
}
