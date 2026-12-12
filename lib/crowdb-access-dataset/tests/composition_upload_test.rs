// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/composition.rs"]
#[allow(dead_code)]
mod common;
#[path = "common/publication.rs"]
mod publication;
#[path = "common/composition_resource.rs"]
mod resource;
#[path = "common/split_store.rs"]
mod split_store;
#[path = "common/upload.rs"]
#[allow(dead_code)]
mod upload;
use crowdb_access_dataset::*;

#[tokio::test]
async fn reclaimed_snapshot_retires_its_upload_owner_after_index_cleanup() {
    let (store, authority, identity, parent) = split_store::fixture().await;
    let clock = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1000));
    let authority = authority.with_reclaim_clock_for_tests(clock.clone());
    let resource::TestUploadedResource {
        uploads,
        location,
        mut request,
    } = resource::TestUploadedResource::new(store, &identity).await;
    request.parent = Some(parent);
    let snapshot = SnapshotId::random();
    authority
        .prepare_composition_resource(
            &identity,
            snapshot,
            &request,
            Some(&uploads),
            &ReadCancellation::new(),
        )
        .await
        .unwrap();
    authority
        .publish_snapshot_candidate(&identity, &common::attempt(&authority, &identity, snapshot).await)
        .await
        .unwrap();
    let record = authority.get_snapshot(&identity, snapshot).await.unwrap();
    let mut upload_cursor = SnapshotUploadCleanup::default();
    let other_owner = OperationId::random();
    uploads.claim(&location, other_owner, 3).await.unwrap();
    assert!(matches!(
        authority
            .reclaim_snapshot_uploads_step(&identity, snapshot, &uploads, &mut upload_cursor)
            .await,
        Err(UploadReclaimError::Authority(AuthorityError::SnapshotProtected))
    ));
    let root = authority
        .prepare_snapshot_candidate(
            &identity,
            None,
            publication::publication_manifest(3),
            OperationId::random(),
        )
        .await
        .unwrap();
    authority
        .publish_snapshot_candidate(&identity, &common::attempt(&authority, &identity, root).await)
        .await
        .unwrap();
    authority.begin_reclaim(&identity, snapshot).await.unwrap();
    clock.store(2200, std::sync::atomic::Ordering::Release);
    authority
        .reclaim_snapshot_metadata_for_tests(&identity, snapshot)
        .await
        .unwrap();
    let progress = authority
        .reclaim_snapshot_uploads_step(&identity, snapshot, &uploads, &mut upload_cursor)
        .await
        .unwrap();
    assert!(progress.complete);
    assert_eq!(progress.retired_references, 1);
    let mut retired = false;
    let mut cursor = SnapshotReclaimCursor::new(identity.clone(), snapshot);
    for _ in 0..100 {
        let status = authority
            .advance_snapshot_reclaim(&uploads, &mut cursor, &ReadCancellation::new())
            .await
            .unwrap();
        if status.complete {
            assert_eq!(status.phase, SnapshotReclaimPhase::Complete);
            assert!(status.physical_cleanup_deferred);
            retired = true;
            break;
        }
    }
    assert!(retired);
    assert_eq!(
        authority
            .reclaim_snapshot_uploads_step(&identity, snapshot, &uploads, &mut upload_cursor)
            .await
            .unwrap(),
        progress
    );
    assert!(matches!(
        uploads.abort(&location).await,
        Err(UploadError::Conflict)
    ));
    assert!(matches!(
        uploads.claim(&location, record.publication.operation, 4).await,
        Err(UploadError::Conflict)
    ));
    uploads.retire_owner(&location, other_owner).await.unwrap();
    assert!(uploads.abort(&location).await.unwrap().cleanup_complete);
}
