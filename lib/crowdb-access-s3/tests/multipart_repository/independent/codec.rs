// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{modern_session, TestIndependent};
use crowdb_access_s3::metadata::{MultipartRecordError, MultipartRepositoryError, MultipartSessionRecord};

#[test]
fn only_version_five_with_zero_reserved_byte_decodes() {
    let session = modern_session();
    let bytes = session.encode().unwrap();
    assert_eq!(&bytes[..5], b"S3MS\x05");
    for version in [3, 4, 6] {
        let mut invalid = bytes.clone();
        invalid[4] = version;
        assert_eq!(
            MultipartSessionRecord::decode(
                &invalid,
                session.bucket_id,
                &session.object_key,
                &session.upload_id
            ),
            Err(MultipartRecordError::Invalid)
        );
    }
    let mut invalid = bytes;
    let reserved = invalid.len() - 2;
    invalid[reserved] = 1;
    assert_eq!(
        MultipartSessionRecord::decode(
            &invalid,
            session.bucket_id,
            &session.object_key,
            &session.upload_id
        ),
        Err(MultipartRecordError::Invalid)
    );
}

#[tokio::test]
async fn historical_upload_cannot_be_loaded_or_aborted() {
    let test = TestIndependent::new().await;
    let key = test.upload_key();
    let mut retired = test.session.encode().unwrap();
    retired[4] = 4;
    test.store.put(key.clone(), retired.clone()).await.unwrap();
    let before = test.probe.counts();
    assert!(matches!(
        test.repository.load(&test.session).await,
        Err(MultipartRepositoryError::Record(MultipartRecordError::Invalid))
    ));
    assert!(matches!(
        test.repository.abort(&test.session).await,
        Err(MultipartRepositoryError::Record(MultipartRecordError::Invalid))
    ));
    assert_eq!(test.delta(before), (2, 0));
    assert_eq!(test.store.get(key).await.unwrap().unwrap().value, retired);
}
