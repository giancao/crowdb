// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_access_s3::metadata::MultipartRepositoryError;

use super::{modern_session, part, selection, MultipartPartRecord, TestIndependent};

fn sized_part(number: u16, length: u64) -> MultipartPartRecord {
    let mut value = part();
    value.number = number;
    value.length = length;
    value.locations[0].logical_length = length;
    value.locations[0].length = crowdb_protocol::frame::framed_physical_length(length).unwrap();
    value
}

#[tokio::test]
async fn exact_product_bound_allows_independent_parts_but_still_enforces_completion_object_limit() {
    let mut session = modern_session();
    session.max_parts = 2;
    session.max_part_bytes = 6 * 1024 * 1024;
    session.max_object_bytes = 8 * 1024 * 1024;
    session.max_staged_bytes = 12 * 1024 * 1024;
    assert!(session.encode().unwrap().starts_with(b"S3MS\x05"));
    let test = TestIndependent::with_session(session).await;
    let mut requested = Vec::new();
    for number in 1..=2 {
        let value = sized_part(number, 5 * 1024 * 1024);
        let before = test.probe.counts();
        let start = test.probe.operation_log().len();
        test.repository
            .put_stream_part(&test.session, &value, 110)
            .await
            .unwrap();
        assert_eq!(test.delta(before), (3, 2));
        test.assert_no_upload_writes(start);
        requested.extend(selection(&value));
    }
    let before = test.probe.counts();
    assert!(matches!(
        test.repository
            .freeze_completion(&test.session, &requested, 120)
            .await,
        Err(MultipartRepositoryError::InvalidPart)
    ));
    assert_eq!(test.delta(before), (3, 0));
    assert_eq!(
        test.repository.load(&test.session).await.unwrap(),
        Some(test.session.clone())
    );
    assert_eq!(test.raw_upload().await.len(), 5);
}

#[tokio::test]
async fn independent_number_and_size_limits_fail_before_generation_or_pointer_writes() {
    let test = TestIndependent::new().await;
    let too_big = sized_part(1, test.session.max_part_bytes + 1);
    let mut zero_number = part();
    zero_number.number = 0;
    let mut too_high = part();
    too_high.number = test.session.max_parts + 1;
    for invalid in [too_big, zero_number, too_high] {
        let before = test.probe.counts();
        assert!(matches!(
            test.repository
                .put_stream_part(&test.session, &invalid, 110)
                .await,
            Err(MultipartRepositoryError::Conflict)
        ));
        assert_eq!(test.delta(before), (1, 0));
    }
    assert_eq!(test.raw_upload().await.len(), 1);
}

#[tokio::test]
async fn impossible_or_overflowing_part_bounds_fail_before_begin_writes() {
    let (repository, probe, _) = super::super::repository_with_probe().await;
    for (parts, bytes, staged) in [(2, 8, 15), (2, u64::MAX / 2 + 1, u64::MAX)] {
        let mut session = modern_session();
        session.max_parts = parts;
        session.max_part_bytes = bytes;
        session.max_object_bytes = bytes;
        session.max_staged_bytes = staged;
        let invalid = crowdb_access_s3::metadata::MultipartRecordError::Invalid;
        assert_eq!(session.encode(), Err(invalid));
        assert!(matches!(
            repository.begin(&session).await,
            Err(MultipartRepositoryError::Record(
                crowdb_access_s3::metadata::MultipartRecordError::Invalid
            ))
        ));
        assert_eq!(probe.counts(), (0, 0));
    }
}
