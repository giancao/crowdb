// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkState, ChunkType};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::{decode_chunk_record, encode_chunk_record};

#[test]
fn chunk_record_codec_round_trips_and_rejects_raw_or_corrupt_envelopes() {
    let chunk = Chunk {
        id: Some(ChunkId { high: 1, low: 2 }),
        chunk_type: ChunkType::S3Shared as i32,
        state: ChunkState::Sealed as i32,
        capacity: 1024,
        sealed_length: 1024,
        ..Default::default()
    };
    let encoded = encode_chunk_record(&chunk).unwrap();
    assert_eq!(&encoded[..8], b"CCHK\x03\x00\x00\x00");
    assert_eq!(decode_chunk_record(&encoded).unwrap(), chunk);

    let raw = bincode::serialize(&chunk).unwrap();
    assert!(decode_chunk_record(&raw).is_err());

    let mut wrong_version = encoded.clone();
    wrong_version[4] = 2;
    assert!(decode_chunk_record(&wrong_version).is_err());

    let mut trailing = encoded.clone();
    trailing.push(0);
    assert!(decode_chunk_record(&trailing).is_err());
    assert!(decode_chunk_record(&encoded[..8]).is_err());
}
