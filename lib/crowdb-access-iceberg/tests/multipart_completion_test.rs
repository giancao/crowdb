// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[allow(dead_code)]
#[path = "common/multipart.rs"]
mod fixtures;
#[path = "common/multipart_stream.rs"]
mod stream;

use crowdb_access_iceberg::error::ValidationError;
use crowdb_access_iceberg::file::{FileIdentity, MultipartPart, MultipartSelection};
use crowdb_access_iceberg::key::FileId;

fn part(number: u16) -> MultipartPart {
    let session = fixtures::session();
    MultipartPart {
        upload: session.upload,
        number,
        revision: 1,
        modified_ms: 101,
        owner: FileIdentity {
            file: FileId::random(),
            ..session.owner
        },
        stream: stream::descriptor(b"payload", u64::from(number)),
    }
}

#[test]
fn frozen_selection_is_ordered_versioned_and_independently_bounded() {
    let first = part(1);
    let second = part(2);
    let selection = MultipartSelection::with_stream_parts(&[first.clone(), second.clone()]).unwrap();
    let encoded = selection.encode();
    assert_eq!(MultipartSelection::decode(&encoded).unwrap(), selection);
    let mut retired = encoded[..7 + 2 * 42].to_vec();
    retired[4] = 1;
    assert_eq!(MultipartSelection::decode(&retired), Err(ValidationError::Record));
    for index in [0, 5, 7, 17, encoded.len() - 1] {
        let mut corrupt = encoded.clone();
        corrupt[index] ^= 0xff;
        assert!(MultipartSelection::decode(&corrupt).is_err());
    }
    assert!(MultipartSelection::with_stream_parts(&[]).is_err());
    assert!(MultipartSelection::with_stream_parts(&[first.clone(), first.clone()]).is_err());
    assert!(MultipartSelection::with_stream_parts(&[second, first]).is_err());
    let mut zero = part(3);
    zero.revision = 0;
    assert!(MultipartSelection::with_stream_parts(&[zero]).is_err());
}

#[test]
fn streamed_selection_rejects_oversized_snapshot_before_copying_part_locations() {
    let mut part = part(1);
    part.stream
        .bytes
        .resize(crowdb_access_iceberg::operation::MAX_PAYLOAD_BYTES, 0);
    assert_eq!(
        MultipartSelection::with_stream_parts(&[part]),
        Err(ValidationError::RecordTooLarge)
    );
}

#[test]
fn part_rejects_trailing_location_bytes_and_composite_etags() {
    let mut invalid = part(1);
    invalid.stream.bytes.push(0);
    assert!(invalid.validate().is_err());
    let mut invalid = part(1);
    invalid.stream.etag.push_str("-1");
    assert!(invalid.validate().is_err());
}
