#[path = "common/store.rs"]
mod common;
#[path = "common/file.rs"]
mod file;
#[path = "common/multipart.rs"]
mod fixtures;
#[path = "common/multipart_stream.rs"]
mod stream;

use std::sync::atomic::Ordering;

use crowdb_access_iceberg::catalog::{CatalogError, CatalogStore};
use crowdb_access_iceberg::file::{
    FileContent, FileIdentity, MultipartPart, MultipartPhase, MultipartRepository, MultipartSession,
};
use crowdb_access_iceberg::key::FileId;
use crowdb_access_iceberg::operation::mutation_identity;
use crowdb_access_iceberg::record::StorageRecord;
use crowdb_protocol::chunkdb::rpc::Location;
use crowdb_protocol::common::ChunkId;

async fn setup() -> (file::TestFile, MultipartSession) {
    let fixture = file::TestFile::new(common::TestStore::default()).await;
    let mut session = fixtures::session();
    session.context = fixture.context;
    session.owner = FileIdentity {
        table: fixture.table,
        file: fixture.record("file", b"{}").file,
    };
    session.location = fixture.table.file("file").unwrap();
    (fixture, session)
}

async fn load(repository: &MultipartRepository, session: &MultipartSession) -> MultipartSession {
    repository
        .load(session.context, session.upload)
        .await
        .unwrap()
        .unwrap()
}

fn stream_part(session: &MultipartSession, number: u16, chunk_low: u64) -> MultipartPart {
    MultipartPart {
        upload: session.upload,
        number,
        revision: 1,
        modified_ms: 101,
        owner: FileIdentity {
            file: FileId::random(),
            ..session.owner
        },
        stream: stream::from_content(
            10,
            FileContent::from_locations(
                &[Location {
                    chunk_id: Some(ChunkId {
                        high: 7,
                        low: chunk_low,
                    }),
                    offset: 0,
                    length: 44,
                    logical_offset: 0,
                    logical_length: 10,
                    padding_length: 0,
                }],
                10,
                "0123456789abcdef0123456789abcdef".into(),
            )
            .unwrap(),
        ),
    }
}

#[tokio::test]
async fn streamed_parts_commit_independently_without_session_mutations() {
    let (fixture, initial) = setup().await;
    let repository = MultipartRepository::new(fixture.store.clone());
    let writes = fixture.store.writes.load(Ordering::SeqCst);
    let reads = fixture.store.reads.load(Ordering::SeqCst);
    let created = repository.begin(&initial, 100).await.unwrap();
    assert_eq!(created, initial);
    assert_eq!(fixture.store.writes.load(Ordering::SeqCst) - writes, 1);
    assert_eq!(fixture.store.reads.load(Ordering::SeqCst) - reads, 1);
    let writes = fixture.store.writes.load(Ordering::SeqCst);
    let reads = fixture.store.reads.load(Ordering::SeqCst);
    let first_input = stream_part(&initial, 1, 1);
    let second_input = stream_part(&initial, 2, 2);
    let (first, second) = tokio::join!(
        repository.put_stream_part(&initial, &first_input, 101),
        repository.put_stream_part(&initial, &second_input, 101),
    );
    let first = first.unwrap().unwrap();
    let second = second.unwrap().unwrap();
    assert_eq!(first.revision, 1);
    assert_eq!(second.revision, 1);
    assert_eq!(fixture.store.writes.load(Ordering::SeqCst) - writes, 2);
    assert_eq!(fixture.store.reads.load(Ordering::SeqCst) - reads, 2);
    assert!(!fixture.store.values.load().keys().any(|key| matches!(
        crowdb_access_iceberg::key::IcebergKey::decode(key),
        Ok(crowdb_access_iceberg::key::IcebergKey::Catalog {
            scope: crowdb_access_iceberg::key::CatalogScope::OperationPayload,
            ..
        })
    )));
    assert_eq!(load(&repository, &initial).await, initial);
    let replacement = repository
        .put_stream_part(&initial, &stream_part(&initial, 1, 3), 102)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement.revision, 2);
    assert_eq!(
        repository.part_for_upload(&initial, 1).await.unwrap(),
        Some(replacement)
    );
    assert!(repository.abort(&initial).await.unwrap());
    assert!(repository
        .put_stream_part(&initial, &stream_part(&initial, 3, 4), 103)
        .await
        .unwrap()
        .is_some());
    assert_eq!(load(&repository, &initial).await.phase, MultipartPhase::Aborted);
}

#[tokio::test]
async fn streamed_part_lost_cas_reply_returns_unknown_and_client_retry_replaces_the_part() {
    let (fixture, initial) = setup().await;
    let repository = MultipartRepository::new(fixture.store.clone());
    repository.begin(&initial, 100).await.unwrap();
    fixture
        .store
        .fail_after
        .store(fixture.store.writes.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
    let reads = fixture.store.reads.load(Ordering::SeqCst);
    assert!(repository
        .put_stream_part(&initial, &stream_part(&initial, 1, 1), 101)
        .await
        .is_err());
    assert_eq!(fixture.store.reads.load(Ordering::SeqCst) - reads, 1);
    let published = repository
        .put_stream_part(&initial, &stream_part(&initial, 1, 2), 102)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published.revision, 2);
    assert_eq!(
        repository.part_for_upload(&initial, 1).await.unwrap(),
        Some(published)
    );
    assert_eq!(load(&repository, &initial).await, initial);
}

#[tokio::test]
async fn session_replay_and_abort_preserve_authority_after_response_loss() {
    let (fixture, initial) = setup().await;
    let repository = MultipartRepository::new(fixture.store.clone());
    fixture
        .store
        .fail_after
        .store(fixture.store.writes.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
    assert!(repository.begin(&initial, 100).await.is_err());
    assert_eq!(repository.begin(&initial, 101).await.unwrap(), initial);
    let mut changed = initial.clone();
    changed.principal = [9; 32];
    assert!(matches!(
        repository.begin(&changed, 101).await,
        Err(CatalogError::Conflict)
    ));
    fixture
        .store
        .fail_after
        .store(fixture.store.writes.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
    assert!(repository.abort(&initial).await.is_err());
    let aborted = load(&repository, &initial).await;
    assert_eq!(aborted.phase, MultipartPhase::Aborted);
    assert_eq!(
        repository.begin(&initial, initial.expires_ms).await.unwrap(),
        aborted
    );
    assert!(repository
        .put_stream_part(&aborted, &stream_part(&aborted, 1, 1), 101)
        .await
        .is_err());
    assert!(!repository.abort(&initial).await.unwrap());
}

#[tokio::test]
async fn abort_retains_frozen_completion_evidence_without_physical_deletion() {
    let (fixture, mut session) = setup().await;
    session.phase = MultipartPhase::Completing;

    session.completion = Some(fixtures::completion(&session));
    let key = session.key().encode().unwrap();
    let value = StorageRecord::MultipartSession(Box::new(session.clone()))
        .encode()
        .unwrap();
    fixture
        .store
        .compare_exchange(&key, None, &value, mutation_identity(&key, None, &value))
        .await
        .unwrap();
    let repository = MultipartRepository::new(fixture.store.clone());
    assert!(repository.abort(&session).await.unwrap());
    let aborted = load(&repository, &session).await;
    assert_eq!(aborted.completion, session.completion);
    assert_eq!(aborted.phase, MultipartPhase::Aborted);
}
