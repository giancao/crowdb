#[path = "common/file_blocks.rs"]
mod blocks;
#[path = "common/store.rs"]
mod common;
#[path = "common/file.rs"]
mod file;
#[path = "common/multipart_recovery_store.rs"]
mod scan;
#[path = "common/multipart_stream.rs"]
mod stream;

use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

use crowdb_access_iceberg::file::{
    FileIdentity, MultipartLimits, MultipartPart, MultipartPhase, MultipartRecovery, MultipartRepository,
    MultipartSelection, MultipartSession,
};
use crowdb_access_iceberg::key::{FileId, OperationId};

#[tokio::test]
async fn empty_recovery_page_only_reads_context() {
    let fixture = file::TestFile::new(common::TestStore::default()).await;
    let before = fixture.store.values.load_full();
    let reads = fixture.store.reads.load(Ordering::SeqCst);
    let writes = fixture.store.writes.load(Ordering::SeqCst);
    let recovery = MultipartRecovery::new(fixture.store.clone());
    let report = recovery.recover_page(fixture.context, None, 200).await.unwrap();
    assert_eq!((report.progressed, report.retained, report.deferred), (0, 0, 0));
    assert!(report.failures.is_empty());
    assert_eq!(fixture.store.reads.load(Ordering::SeqCst) - reads, 2);
    assert_eq!(fixture.store.writes.load(Ordering::SeqCst), writes);
    assert_eq!(*fixture.store.values.load_full(), *before);
}

fn session(fixture: &file::TestFile, identity: u8, ttl_ms: u64) -> MultipartSession {
    let record = fixture.record(&format!("{identity}.json"), b"{}");
    MultipartSession {
        context: fixture.context,
        upload: OperationId::from_bytes(&[identity; 16]).unwrap(),
        owner: FileIdentity {
            table: fixture.table,
            file: record.file,
        },
        location: record.location,
        principal: [1; 32],
        revision: 1,
        created_ms: 100,
        expires_ms: 100 + ttl_ms,
        limits: MultipartLimits {
            max_parts: 1,
            max_part_bytes: 100,
            max_file_bytes: 100,
            max_staged_bytes: 100,
            ttl_ms,
        },
        phase: MultipartPhase::Open,

        completion: None,
        published: None,
    }
}

#[tokio::test]
async fn background_recovery_never_opens_payload_and_does_not_starve_later_expiry() {
    let fixture = file::TestFile::new(common::TestStore::default()).await;
    let blocks = Arc::new(blocks::TestBlocks::default());
    let repository = MultipartRepository::new(fixture.store.clone());
    let mut first = session(&fixture, 1, 1000);
    let second = session(&fixture, 2, 50);
    repository.begin(&first, 100).await.unwrap();
    repository.begin(&second, 100).await.unwrap();
    let owner = FileIdentity {
        file: FileId::random(),
        ..first.owner
    };
    let descriptor = stream::stored(blocks.as_ref(), owner, b"{}").await;
    let part = MultipartPart {
        upload: first.upload,
        number: 1,
        revision: 1,
        modified_ms: 101,
        owner,
        stream: descriptor,
    };
    assert_eq!(
        repository.put_stream_part(&first, &part, 101).await.unwrap(),
        Some(part.clone())
    );
    first = repository
        .load(first.context, first.upload)
        .await
        .unwrap()
        .unwrap();
    first = repository
        .load(first.context, first.upload)
        .await
        .unwrap()
        .unwrap();
    let selection = MultipartSelection::with_stream_parts(std::slice::from_ref(&part)).unwrap();
    repository
        .freeze_completion(&first, &selection, 102)
        .await
        .unwrap();
    first = repository
        .load(first.context, first.upload)
        .await
        .unwrap()
        .unwrap();
    blocks.pause_reads.store(true, Ordering::SeqCst);
    let recovery = MultipartRecovery::new(fixture.store.clone())
        .with_session_timeout(Duration::from_millis(20))
        .unwrap();
    let report = tokio::time::timeout(
        Duration::from_secs(1),
        recovery.recover_page(first.context, None, 200),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!((report.retained, report.progressed), (1, 1));
    assert!(report.failures.is_empty());
    assert_eq!(
        repository
            .load(first.context, first.upload)
            .await
            .unwrap()
            .unwrap(),
        first
    );
    assert_eq!(
        repository
            .load(second.context, second.upload)
            .await
            .unwrap()
            .unwrap()
            .phase,
        MultipartPhase::Aborted
    );
    blocks.pause_reads.store(false, Ordering::SeqCst);
    let report = recovery.recover_page(first.context, None, 200).await.unwrap();
    assert_eq!((report.deferred, report.progressed, report.retained), (0, 0, 2));
    assert!(report.failures.is_empty());
    assert_eq!(
        repository
            .load(first.context, first.upload)
            .await
            .unwrap()
            .unwrap()
            .completion
            .unwrap()
            .progress
            .completed_bytes,
        0
    );
}

#[test]
fn recovery_session_timeout_rejects_missing_and_unbounded_deadlines() {
    for timeout in [Duration::ZERO, Duration::from_secs(61)] {
        let recovery = MultipartRecovery::new(Arc::new(common::TestStore::default()));
        assert!(recovery.with_session_timeout(timeout).is_err());
    }
}
