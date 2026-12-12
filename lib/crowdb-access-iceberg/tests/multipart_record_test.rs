#[path = "common/multipart.rs"]
mod fixtures;
#[path = "common/multipart_stream.rs"]
mod stream;

use crowdb_access_iceberg::file::{FileIdentity, MultipartPart, MultipartPhase};
use crowdb_access_iceberg::key::{CatalogId, CatalogScope, FileId, IcebergKey};
use crowdb_access_iceberg::record::StorageRecord;

// Each fixture contains the old writer's big-endian key length, key and record.
fn split_fixture(bytes: &[u8]) -> (&[u8], &[u8]) {
    let length = u16::from_be_bytes([bytes[0], bytes[1]]);
    bytes[2..].split_at(usize::from(length))
}

#[test]
fn retired_global_admission_and_session_credit_are_rejected() {
    use crowdb_access_iceberg::error::ValidationError;
    let (key, session) = split_fixture(include_bytes!("fixtures/session-credit.bin"));
    let session_key = IcebergKey::decode(key).unwrap();
    assert_eq!(
        StorageRecord::decode(&session_key, session),
        Err(ValidationError::Record)
    );
    let (key, admission) = split_fixture(include_bytes!("fixtures/admission-credit.bin"));
    assert_eq!(IcebergKey::decode(key), Err(ValidationError::Key));
    assert_eq!(
        StorageRecord::decode(&session_key, admission),
        Err(ValidationError::Record)
    );
}

#[test]
fn retired_tree_parts_and_publication_candidates_are_rejected() {
    for fixture in [
        include_bytes!("fixtures/tree-part.bin").as_slice(),
        include_bytes!("fixtures/tree-publication.bin").as_slice(),
    ] {
        let (key, value) = split_fixture(fixture);
        assert_eq!(
            StorageRecord::decode(&IcebergKey::decode(key).unwrap(), value),
            Err(crowdb_access_iceberg::error::ValidationError::Record)
        );
    }
}

#[tokio::test]
async fn native_multipart_identity_round_trips_the_full_storage_path() {
    let mut session = fixtures::session();
    session.owner.table.storage_namespace = crowdb_access_iceberg::key::NamespaceId::random();
    session.location = session.owner.table.file(session.location.relative_key()).unwrap();
    let record = StorageRecord::MultipartSession(Box::new(session.clone()));
    assert_eq!(
        StorageRecord::decode(&session.key(), &record.encode().unwrap()).unwrap(),
        record
    );
    session.owner.table.storage_namespace = crowdb_access_iceberg::key::NamespaceId::random();
    assert!(session.validate().is_err());
}

#[test]
fn retired_partial_progress_is_rejected_before_recovery_or_gc() {
    let (key, value) = split_fixture(include_bytes!("fixtures/partial-multipart.bin"));
    let key = IcebergKey::decode(key).unwrap();
    assert_eq!(
        StorageRecord::decode(&key, value),
        Err(crowdb_access_iceberg::error::ValidationError::Record)
    );
}

#[tokio::test]
async fn multipart_records_round_trip_open_completing_publishing_published_and_aborted_states() {
    let mut session = fixtures::session();
    let check = |session: &crowdb_access_iceberg::file::MultipartSession| {
        let record = StorageRecord::MultipartSession(Box::new(session.clone()));
        let bytes = record.encode().unwrap();
        assert!(bytes.len() < 4096);
        assert_eq!(StorageRecord::decode(&session.key(), &bytes).unwrap(), record);
    };
    check(&session);
    let owner = FileIdentity {
        file: FileId::random(),
        ..session.owner
    };
    let descriptor = stream::descriptor(b"bytes", 1);
    session.phase = MultipartPhase::Completing;
    session.completion = Some(fixtures::completion(&session));
    check(&session);
    let completion = session.completion.as_mut().unwrap();
    completion.progress.next_part = 1;
    completion.progress.completed_bytes = descriptor.length;
    completion.publication = Some(completion.selection.clone());
    session.phase = MultipartPhase::Publishing;
    check(&session);
    session.phase = MultipartPhase::Published;
    session.published = Some(FileId::random());
    check(&session);
    session.phase = MultipartPhase::Aborted;
    session.published = None;
    check(&session);
    session.phase = MultipartPhase::Conflicted;
    check(&session);
    let part = MultipartPart {
        upload: session.upload,
        number: 1,
        revision: 2,
        modified_ms: 101,
        owner,
        stream: descriptor,
    };
    let record = StorageRecord::MultipartPart(Box::new(part.clone()));
    let bytes = record.encode().unwrap();
    assert!(bytes.len() < 1024);
    assert_eq!(StorageRecord::decode(&part.key(), &bytes).unwrap(), record);
    let mut wrong = part;
    wrong.modified_ms = 0;
    assert!(StorageRecord::MultipartPart(Box::new(wrong.clone()))
        .encode()
        .is_err());
    wrong.modified_ms = 101;
    wrong.number = 2;
    assert!(StorageRecord::decode(&wrong.key(), &bytes).is_err());
}

#[test]
fn multipart_keys_and_record_envelopes_reject_foreign_or_invalid_domains() {
    let session = fixtures::session();
    let record = StorageRecord::MultipartSession(Box::new(session.clone()));
    let bytes = record.encode().unwrap();
    let mut other = session.clone();
    other.context.catalog = CatalogId::random();
    assert!(StorageRecord::decode(&other.key(), &bytes).is_err());
    assert!(StorageRecord::MultipartSession(Box::new(other)).encode().is_err());
    for number in [0_u16, 10_001, u16::MAX] {
        let mut suffix = session.upload.as_bytes().to_vec();
        suffix.extend_from_slice(&number.to_be_bytes());
        let key = IcebergKey::Catalog {
            catalog: session.context.catalog,
            scope: CatalogScope::MultipartPart,
            suffix,
        };
        assert!(key.encode().is_err());
    }
    let encoded_key = session.key().encode().unwrap();
    assert_eq!(IcebergKey::decode(&encoded_key).unwrap(), session.key());
    let mut bytes = bytes;
    bytes.truncate(8);
    assert!(StorageRecord::decode(&session.key(), &bytes).is_err());
}

#[test]
fn multipart_decoder_rejects_unknown_phases_and_invalid_raw_revisions() {
    use crowdb_protocol::iceberg_fb::{root_as_fbiceberg_record, FBMultipartSession};
    let session = fixtures::session();
    let original = StorageRecord::MultipartSession(Box::new(session.clone()))
        .encode()
        .unwrap();
    let offsets = {
        let envelope = root_as_fbiceberg_record(&original).unwrap();
        let value = envelope.value_as_fbmultipart_session().unwrap();
        let table = value._tab;
        (
            table.loc() + usize::from(table.vtable().get(FBMultipartSession::VT_PHASE)),
            table.loc() + usize::from(table.vtable().get(FBMultipartSession::VT_REVISION)),
        )
    };
    let mut bytes = original.clone();
    bytes[offsets.0] = 255;
    assert!(StorageRecord::decode(&session.key(), &bytes).is_err());
    let mut bytes = original;
    bytes[offsets.1..offsets.1 + 8].fill(0);
    assert!(StorageRecord::decode(&session.key(), &bytes).is_err());
}
