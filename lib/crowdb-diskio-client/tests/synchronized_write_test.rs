// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/synchronized_peer.rs"]
mod peer;

use bytes::Bytes;
use crowdb_diskio_client::{DiskId, DiskioError, Durability, OperationOptions, SegmentTarget};
use crowdb_protocol::diskio_fb::FBDiskIoRetCode;
use peer::TestDiskioPeer;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn target() -> SegmentTarget {
    SegmentTarget::new(DiskId::new(1, 2), 0, 0, 1024, 4096).unwrap()
}
fn options() -> OperationOptions {
    OperationOptions::within(Duration::from_secs(3))
}

#[tokio::test]
async fn synchronized_write_waits_for_its_proof_and_needs_no_fsync_rpc() {
    let peer = TestDiskioPeer::start(true, true, FBDiskIoRetCode::Success).await;
    let client = peer.client();
    let operation = tokio::spawn(async move {
        client
            .write(
                target(),
                0,
                Bytes::from_static(&[7; 32]),
                Durability::Fsync,
                options(),
            )
            .await
    });
    peer.wait_for_write().await;
    assert!(!operation.is_finished());
    assert_eq!(peer.counts.fsyncs.load(Ordering::Relaxed), 0);
    peer.gate.notify_one();
    operation.await.unwrap().unwrap();
    assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.sync_requests.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.fsyncs.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn expired_write_deadline_rejects_before_submission() {
    let peer = TestDiskioPeer::start(true, false, FBDiskIoRetCode::Success).await;
    let mut expired = options();
    expired.deadline = std::time::Instant::now();
    assert_eq!(
        peer.client()
            .write(
                target(),
                0,
                Bytes::from_static(&[7; 32]),
                Durability::Fsync,
                expired
            )
            .await,
        Err(DiskioError::DeadlineExceeded)
    );
    assert_eq!(peer.counts.writes.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn initialization_never_retries_an_uncertain_response() {
    let peer = TestDiskioPeer::start(true, false, FBDiskIoRetCode::ConnectionError).await;
    let result = peer
        .client_with_attempts(3)
        .write(
            target(),
            0,
            Bytes::from_static(&[7; 32]),
            Durability::Fsync,
            options().without_write_retries(),
        )
        .await;
    assert!(
        matches!(result, Err(DiskioError::AmbiguousWrite(_))),
        "{result:?}"
    );
    assert_eq!(peer.counts.writes.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn retries_keep_the_original_write_creation_time() {
    let peer = TestDiskioPeer::start(true, false, FBDiskIoRetCode::ConnectionError).await;
    let result = peer
        .client_with_attempts(3)
        .write(
            target(),
            0,
            Bytes::from_static(&[7; 32]),
            Durability::Fsync,
            options(),
        )
        .await;
    assert!(
        matches!(result, Err(DiskioError::AmbiguousWrite(_))),
        "{result:?}"
    );
    let requests = peer.counts.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].1 > 0);
    assert!(requests.iter().all(|request| request == &requests[0]));
}

#[tokio::test]
async fn synchronized_response_without_proof_fails_without_extra_io() {
    let peer = TestDiskioPeer::start(false, false, FBDiskIoRetCode::Success).await;
    let error = peer
        .client()
        .write(
            target(),
            0,
            Bytes::from_static(&[7; 32]),
            Durability::Fsync,
            options(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, DiskioError::DurabilityFailure(_)));
    assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.sync_requests.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.fsyncs.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn buffered_write_retains_no_flush_semantics() {
    let peer = TestDiskioPeer::start(true, false, FBDiskIoRetCode::Success).await;
    peer.client()
        .write(
            target(),
            0,
            Bytes::from_static(&[7; 32]),
            Durability::Buffered,
            options(),
        )
        .await
        .unwrap();
    assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.sync_requests.load(Ordering::Relaxed), 0);
    assert_eq!(peer.counts.fsyncs.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn bounded_view_splits_synchronize_only_the_final_ordered_request() {
    let peer = TestDiskioPeer::start(true, false, FBDiskIoRetCode::Success).await;
    let views = vec![Bytes::from_static(&[7]); 17];
    peer.client()
        .write_views(target(), 0, views, Durability::Fsync, options())
        .await
        .unwrap();
    assert_eq!(peer.counts.bytes.load(Ordering::Relaxed), 17);
    assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 2);
    assert_eq!(
        peer.counts
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| request.0)
            .collect::<Vec<_>>(),
        vec![0, 16]
    );
    assert_eq!(peer.counts.sync_requests.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.fsyncs.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn failed_flush_or_write_never_produces_success_or_a_fallback_request() {
    for code in [
        FBDiskIoRetCode::FsyncFailed,
        FBDiskIoRetCode::IoError,
        FBDiskIoRetCode::PartialWrite,
    ] {
        let peer = TestDiskioPeer::start(true, false, code).await;
        let error = peer
            .client()
            .write(
                target(),
                0,
                Bytes::from_static(&[7; 32]),
                Durability::Fsync,
                options(),
            )
            .await
            .unwrap_err();
        match code {
            FBDiskIoRetCode::FsyncFailed => assert!(matches!(error, DiskioError::DurabilityFailure(_))),
            FBDiskIoRetCode::IoError => assert!(matches!(error, DiskioError::DiskFailure(_))),
            _ => assert_eq!(error, DiskioError::PartialWrite),
        }
        assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 1);
        assert_eq!(peer.counts.fsyncs.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn compact_writes_bound_padding_descriptors_and_synchronize_the_last_extent() {
    use crowdb_diskio_client::DiskWriteView::{Data, Padding};
    let peer = TestDiskioPeer::start(true, false, FBDiskIoRetCode::Success).await;
    let mut data = Vec::new();
    for _ in 0..70 {
        data.push(Data(Bytes::from_static(&[7; 2048])));
        data.push(Padding(2048));
    }
    peer.client()
        .write_extents(target(), 0, data, Durability::Fsync, options())
        .await
        .unwrap();
    assert_eq!(peer.counts.bytes.load(Ordering::Relaxed), 70 * 2048);
    assert_eq!(peer.counts.physical_bytes.load(Ordering::Relaxed), 70 * 4096);
    assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 2);
    assert_eq!(peer.counts.sync_requests.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.requests.lock().unwrap()[1].0, 64 * 4096);
}

#[tokio::test]
async fn coarse_bitmap_padding_uses_the_mirror_base_across_rpc_boundaries() {
    use crowdb_diskio_client::DiskWriteView::{Data, Padding};
    let peer = TestDiskioPeer::recording().await;
    let target = SegmentTarget::new(DiskId::new(1, 2), 0, 1, 512, 4096).unwrap();
    let extents = (0..33)
        .flat_map(|_| [Data(Bytes::from_static(&[7; 8192])), Padding(24576)])
        .collect();
    peer.client()
        .write_extents(target, 0, extents, Durability::Fsync, options())
        .await
        .unwrap();
    assert_eq!(peer.counts.bytes.load(Ordering::Relaxed), 33 * 8192);
    assert_eq!(peer.counts.physical_bytes.load(Ordering::Relaxed), 33 * 32768);
    assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 2);
    assert_eq!(peer.counts.sync_requests.load(Ordering::Relaxed), 1);
    assert_eq!(peer.counts.requests.lock().unwrap()[1].0, 4096 + (1 << 20));
}

#[tokio::test]
async fn rejects_invalid_padding_before_sending_a_prefix() {
    use crowdb_diskio_client::DiskWriteView::{Data, Padding};
    let peer = TestDiskioPeer::recording().await;
    let data = vec![Data(Bytes::from(vec![7; 1 << 20])), Padding(8192)];
    assert!(matches!(
        peer.client()
            .write_extents(target(), 0, data, Durability::Fsync, options())
            .await,
        Err(DiskioError::InvalidInput(_))
    ));
    assert_eq!(peer.counts.writes.load(Ordering::Relaxed), 0);
}
