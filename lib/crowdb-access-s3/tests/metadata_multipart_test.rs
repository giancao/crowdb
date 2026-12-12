// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_access_multipart::SelectedPart;
use crowdb_access_s3::metadata::{
    new_upload_id, BucketId, MultipartPartRecord, MultipartPhase, MultipartRecordError,
    MultipartSessionRecord,
};
use crowdb_protocol::chunkdb::rpc::Location;
use crowdb_protocol::common::ChunkId;

fn session() -> MultipartSessionRecord {
    MultipartSessionRecord {
        bucket_id: BucketId::new([3; 16]),
        object_key: b"key\0part".to_vec(),
        upload_id: [7; 16],
        revision: 1,
        phase: MultipartPhase::Open,
        created_ms: 100,
        expires_ms: 200,
        content_type: "application/octet-stream".into(),
        attributes: crowdb_access_s3::metadata::UserMetadata::from_headers(&hyper::HeaderMap::from_iter([(
            hyper::header::HeaderName::from_static("x-amz-meta-mtime"),
            hyper::header::HeaderValue::from_static("123.456"),
        )]))
        .unwrap()
        .encode()
        .unwrap(),
        max_parts: 10,
        max_part_bytes: 100,
        max_object_bytes: 500,
        max_staged_bytes: 1_000,
        part_count: 0,
        staged_bytes: 0,

        selection: None,
    }
}

fn part() -> MultipartPartRecord {
    MultipartPartRecord {
        bucket_id: BucketId::new([3; 16]),
        upload_id: [7; 16],
        number: 1,
        revision: 2,
        modified_ms: 150,
        length: 5,
        raw_md5: [9; 16],
        locations: vec![Location {
            chunk_id: Some(ChunkId { high: 1, low: 2 }),
            offset: 10,
            length: 39,
            logical_offset: 0,
            logical_length: 5,
            padding_length: 0,
        }],
    }
}

#[test]
fn generated_upload_ids_sort_by_initiation_millisecond() {
    let first = new_upload_id(100);
    let second = new_upload_id(101);
    assert!(first < second);
    assert_ne!(first, [0; 16]);
    assert_ne!(second, [0; 16]);
}

#[test]
fn session_and_part_records_round_trip_only_under_their_own_keys() {
    let session = session();
    let bytes = session.encode().unwrap();
    assert_eq!(
        MultipartSessionRecord::decode(&bytes, session.bucket_id, &session.object_key, &session.upload_id)
            .unwrap(),
        session
    );
    assert_eq!(
        MultipartSessionRecord::decode(&bytes, session.bucket_id, b"other", &session.upload_id),
        Err(MultipartRecordError::Identity)
    );

    let part = part();
    let bytes = part.encode().unwrap();
    assert_eq!(
        MultipartPartRecord::decode(&bytes, part.bucket_id, &part.upload_id, part.number).unwrap(),
        part
    );
    assert_eq!(
        MultipartPartRecord::decode(&bytes, part.bucket_id, &part.upload_id, 2),
        Err(MultipartRecordError::Identity)
    );
}

// These digests pin the deployed v5 fixed-width encoding, including the reserved
// zero byte before the optional selection. A round trip alone cannot detect a
// writer and reader that both move that field.
#[test]
fn version_five_preserves_open_and_publishing_wire_bytes() {
    use sha2::{Digest, Sha256};

    let mut record = session();
    record.attributes.clear();
    assert_eq!(
        format!("{:x}", Sha256::digest(record.encode().unwrap())),
        "5b9004a8c6ee684474fa7c7d49277d1914d65e3e36c0e7d252d80f664a068897"
    );
    record.phase = MultipartPhase::Publishing;
    record.part_count = 1;
    record.staged_bytes = 5;
    record.selection = Some(vec![SelectedPart {
        number: 1,
        revision: 2,
        digest: [4; 32],
    }]);
    assert_eq!(
        format!("{:x}", Sha256::digest(record.encode().unwrap())),
        "8a3d2ffed6209e7e565fff428a8408ec80e0158af82271bab7b06b1dbdf019b8"
    );
}

#[test]
fn bound_upload_requires_a_nonempty_selection_and_keeps_no_success_phase() {
    let mut session = session();
    session.phase = MultipartPhase::Publishing;
    session.part_count = 1;
    session.staged_bytes = 5;
    session.selection = Some(vec![SelectedPart {
        number: 1,
        revision: 2,
        digest: [4; 32],
    }]);
    assert!(session.encode().unwrap().starts_with(b"S3MS\x05"));
    session.phase = MultipartPhase::Published;
    assert_eq!(session.encode(), Err(MultipartRecordError::Invalid));
    session.phase = MultipartPhase::Publishing;
    session.selection = Some(Vec::new());
    assert_eq!(session.encode(), Err(MultipartRecordError::Invalid));
    session.phase = MultipartPhase::Open;
    assert_eq!(session.encode(), Err(MultipartRecordError::Invalid));
}

#[test]
fn malformed_or_unbounded_records_fail_before_exposure() {
    let mut invalid_part = part();
    invalid_part.locations[0].logical_offset = 1;
    assert_eq!(invalid_part.encode(), Err(MultipartRecordError::Invalid));
    let part = part();
    let mut bytes = part.encode().unwrap();
    bytes.push(0);
    assert_eq!(
        MultipartPartRecord::decode(&bytes, part.bucket_id, &part.upload_id, part.number),
        Err(MultipartRecordError::Invalid)
    );
    let oversized = vec![0; 1024 * 1024 + 1];
    assert_eq!(
        MultipartSessionRecord::decode(&oversized, session().bucket_id, b"key", &[7; 16]),
        Err(MultipartRecordError::TooLarge)
    );
}
