// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Validation, merging and response shape of the shared read-only chunk queries.

use crowdb_console_shared::ops::chunk::{
    chunk_id_text, hash_slot_window, merge_owner_pages, parse_chunk_id, pxgroup_page, ChunkListRequest,
    ChunkQueryError, HashSlotParams, HashSlotRequest, OwnerFailure, PxgroupChunkRequest,
};
use crowdb_protocol::chunkdb::rpc::Chunk;
use crowdb_protocol::common::ChunkId;

fn chunk(high: u64, low: u64, chunk_type: i32) -> Chunk {
    Chunk {
        id: Some(ChunkId { high, low }),
        chunk_type,
        ..Default::default()
    }
}

fn ids(page: &crowdb_console_shared::ops::chunk::ChunkListPage) -> Vec<String> {
    page.chunks
        .iter()
        .map(|listed| chunk_id_text(listed.chunk.id.unwrap()))
        .collect()
}

fn invalid<T: std::fmt::Debug>(result: Result<T, ChunkQueryError>) -> String {
    match result {
        Err(ChunkQueryError::Invalid(message)) => message,
        other => panic!("expected an invalid input, got {other:?}"),
    }
}

#[test]
fn owners_merge_by_chunk_identity_and_a_full_window_names_the_next_one() {
    let request = ChunkListRequest::new("", None, None, Some(2)).unwrap();
    let page = merge_owner_pages(
        &request,
        2,
        vec![
            (7, Ok(vec![chunk(1, 3, 5), chunk(1, 1, 5)])),
            (8, Ok(vec![chunk(1, 1, 5), chunk(1, 2, 6)])),
        ],
        Ok(Vec::new()),
        42,
    );
    assert_eq!(
        ids(&page),
        [
            chunk_id_text(ChunkId { high: 1, low: 1 }),
            chunk_id_text(ChunkId { high: 1, low: 2 })
        ]
    );
    assert_eq!(page.scanned, 2);
    assert_eq!(page.next, Some(chunk_id_text(ChunkId { high: 1, low: 2 })));
    assert!(page.failures.is_empty());
    assert_eq!((page.owners, page.observed_at_ms), (2, 42));

    let last = merge_owner_pages(
        &request,
        1,
        vec![(7, Ok(vec![chunk(1, 1, 5)]))],
        Ok(Vec::new()),
        0,
    );
    assert_eq!(last.next, None);
}

#[test]
fn any_failure_withholds_the_next_window_and_is_listed() {
    let request = ChunkListRequest::new("", None, None, Some(1)).unwrap();
    let page = merge_owner_pages(
        &request,
        2,
        vec![
            (7, Ok(vec![chunk(1, 1, 5), chunk(1, 2, 5)])),
            (8, Err("query timed out".into())),
        ],
        Ok(vec![9]),
        0,
    );
    assert_eq!(page.scanned, 1);
    assert_eq!(page.next, None);
    assert_eq!(
        page.failures,
        [
            OwnerFailure {
                owner: Some("8".into()),
                error: "query timed out".into()
            },
            OwnerFailure {
                owner: Some("9".into()),
                error: "owns hash slots but has no live registration".into()
            },
        ]
    );

    let unreadable = merge_owner_pages(&request, 0, Vec::new(), Err("decode failed".into()), 0);
    assert_eq!(
        unreadable.failures,
        [OwnerFailure {
            owner: None,
            error: "serving hash slot map: decode failed".into()
        }]
    );
}

#[test]
fn prefix_and_type_filter_the_scanned_window_only() {
    let request = ChunkListRequest::new("00000000000000010000000000000002", Some(6), None, Some(2)).unwrap();
    let page = merge_owner_pages(
        &request,
        1,
        vec![(7, Ok(vec![chunk(1, 1, 6), chunk(1, 2, 6), chunk(1, 3, 6)]))],
        Ok(Vec::new()),
        0,
    );
    assert_eq!(ids(&page), [chunk_id_text(ChunkId { high: 1, low: 2 })]);
    assert_eq!(page.scanned, 2);
    assert_eq!(page.next, Some(chunk_id_text(ChunkId { high: 1, low: 2 })));
    let other_type = ChunkListRequest::new("", Some(5), None, Some(2)).unwrap();
    let page = merge_owner_pages(
        &other_type,
        1,
        vec![(7, Ok(vec![chunk(1, 1, 6)]))],
        Ok(Vec::new()),
        0,
    );
    assert!(page.chunks.is_empty());
    assert_eq!(page.scanned, 1);
}

#[test]
fn list_page_json_keeps_the_web_fields_and_lossless_integers() {
    let request = ChunkListRequest::new("", None, None, Some(4)).unwrap();
    let mut large = chunk(u64::MAX, 1, 5);
    large.writer_epoch = u64::MAX;
    let page = merge_owner_pages(&request, 1, vec![(7, Ok(vec![large]))], Ok(Vec::new()), 9);
    let json = page.to_json();
    let mut keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "chunks",
            "failures",
            "next",
            "observed_at_ms",
            "owners",
            "scanned",
            "source"
        ]
    );
    assert_eq!(json["source"], "chunkdb");
    let listed = &json["chunks"][0];
    assert_eq!(listed["owner"], "7");
    assert_eq!(listed["id_hex"], format!("{:016x}{:016x}", u64::MAX, 1));
    assert_eq!(listed["writer_epoch"], u64::MAX.to_string());
}

#[test]
fn chunk_ids_and_list_windows_are_checked_before_any_cluster_access() {
    assert_eq!(
        parse_chunk_id("0000000000000001000000000000000a").unwrap(),
        ChunkId { high: 1, low: 10 }
    );
    for text in [
        "abc",
        "zz000000000000010000000000000002",
        "000000000000000100000000000000020",
    ] {
        assert_eq!(invalid(parse_chunk_id(text)), "Chunk ID must be 32 hex digits");
    }
    assert_eq!(
        invalid(ChunkListRequest::new("not-hex", None, None, None)),
        "Chunk prefix must contain at most 32 hex digits"
    );
    assert_eq!(
        invalid(ChunkListRequest::new(&"0".repeat(33), None, None, None)),
        "Chunk prefix must contain at most 32 hex digits"
    );
    for limit in [0, 257] {
        assert_eq!(
            invalid(ChunkListRequest::new("", None, None, Some(limit))),
            "limit must be between 1 and 256"
        );
    }
    for kind in 1..=10 {
        ChunkListRequest::new("", Some(kind), None, None).unwrap();
    }
    for kind in [0, 11, -1] {
        assert_eq!(
            invalid(ChunkListRequest::new("", Some(kind), None, None)),
            "chunk_type must be between 1 and 10"
        );
    }
    assert_eq!(
        invalid(ChunkListRequest::new("", None, Some("abc"), None)),
        "Chunk ID must be 32 hex digits"
    );
    for limit in [0, 257] {
        assert_eq!(
            invalid(PxgroupChunkRequest::new(0, 1, None, Some(limit), None)),
            "limit must be between 1 and 256"
        );
    }
    for kind in 1..=10 {
        PxgroupChunkRequest::new(0, 1, None, None, Some(kind)).unwrap();
    }
    for kind in [0, 11] {
        assert_eq!(
            invalid(PxgroupChunkRequest::new(0, 1, None, None, Some(kind))),
            "chunk_type must be between 1 and 10"
        );
    }
    assert_eq!(
        invalid(PxgroupChunkRequest::new(0, 1, Some("xyz"), None, None)),
        "start_after must be a hex key token"
    );
}

#[test]
fn hash_slot_queries_need_a_known_layer_view_and_owner() {
    let params = |layer| HashSlotParams {
        layer,
        ..HashSlotParams::default()
    };
    let bounds = "Hash slot limit must be 1–100 and after must be within 0–1023";
    for limit in [0, 101] {
        assert_eq!(
            invalid(HashSlotRequest::new(&HashSlotParams {
                limit: Some(limit),
                ..params("service")
            })),
            bounds
        );
    }
    assert_eq!(
        invalid(HashSlotRequest::new(&HashSlotParams {
            after: Some(1024),
            ..params("service")
        })),
        bounds
    );
    assert_eq!(
        invalid(HashSlotRequest::new(&params("serving"))),
        "Hash slot layer must be service or storage"
    );
    assert_eq!(
        invalid(HashSlotRequest::new(&HashSlotParams {
            view: Some("grid"),
            ..params("service")
        })),
        "Unknown hash slot view"
    );
    for instance_id in [None, Some(0)] {
        assert_eq!(
            invalid(HashSlotRequest::new(&HashSlotParams {
                instance_id,
                ..params("service")
            })),
            "instance_id is required"
        );
    }
    assert_eq!(
        invalid(HashSlotRequest::new(&HashSlotParams {
            group_id: Some(1),
            ..params("storage")
        })),
        "store_id is required"
    );
    assert_eq!(
        invalid(HashSlotRequest::new(&HashSlotParams {
            store_id: Some(0),
            group_id: Some(0),
            ..params("storage")
        })),
        "An ordinary group_id is required"
    );
    for valid in [
        HashSlotParams {
            view: Some("bitmap"),
            ..params("storage")
        },
        HashSlotParams {
            instance_id: Some(3),
            ..params("service")
        },
        HashSlotParams {
            store_id: Some(0),
            group_id: Some(2),
            ..params("storage")
        },
    ] {
        HashSlotRequest::new(&valid).unwrap();
    }
}

#[test]
fn hash_slot_windows_resume_after_the_last_returned_slot() {
    let owned = || [1_u16, 5, 9, 1023].into_iter();
    assert_eq!(hash_slot_window(owned(), None, 2), (vec![1, 5], Some(5)));
    assert_eq!(hash_slot_window(owned(), Some(5), 2), (vec![9, 1023], None));
    assert_eq!(hash_slot_window(owned(), Some(1023), 2), (Vec::new(), None));
}

#[test]
fn group_windows_decode_chunk_records_and_name_the_next_key() {
    let request = PxgroupChunkRequest::new(0, 1, None, Some(3), Some(5)).unwrap();
    let id = [5_u8, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2];
    let key = [b"/chunk/".as_slice(), &id].concat();
    let record = crowdb_protocol::encode_chunk_record(&chunk(1, 2, 5)).unwrap();
    let raw_bincode = bincode::serialize(&chunk(1, 2, 5)).unwrap();
    let page = pxgroup_page(
        &request,
        vec![
            (key.clone(), record),
            ([b"/chunk/".as_slice(), &id[..8]].concat(), Vec::new()),
            ([b"/chunk/".as_slice(), &[6; 16]].concat(), raw_bincode),
        ],
        true,
    );
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].chunk_id, hex::encode(id));
    assert_eq!(page.items[0].key_hex, hex::encode(&key));
    assert_eq!(page.items[0].metadata.as_ref().unwrap().chunk_type, 5);
    assert!(
        page.items[1].metadata.is_none(),
        "raw bincode without the CCHK v3 envelope must not decode"
    );
    assert_eq!(
        page.next_start_after,
        Some(hex::encode([b"/chunk/".as_slice(), &[6; 16]].concat()))
    );
    let json = page.to_json();
    assert_eq!(json["source"], "pxgroup");
    assert_eq!(json["items"][0]["strip_count"], 0);
    assert_eq!(json["items"][1]["chunk_type"], serde_json::Value::Null);
    assert_eq!(
        pxgroup_page(&request, Vec::<(Vec<u8>, Vec<u8>)>::new(), false).next_start_after,
        None
    );
}
