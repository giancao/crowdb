// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(dead_code)]

use crowdb_access_iceberg::file::{FileBlockStore, FileContent, FileIdentity, MultipartStreamPart};
use crowdb_protocol::{chunkdb::rpc::Location, common::ChunkId};
use md5::{Digest, Md5};

pub fn from_content(length: u64, content: FileContent) -> MultipartStreamPart {
    let FileContent::Locations { bytes, etag } = content else {
        panic!("expected stream locations")
    };
    MultipartStreamPart { length, bytes, etag }
}

pub fn descriptor(input: &[u8], chunk: u64) -> MultipartStreamPart {
    let length = input.len() as u64;
    let locations: Vec<_> = (!input.is_empty())
        .then_some(Location {
            chunk_id: Some(ChunkId { high: 7, low: chunk }),
            offset: 0,
            length: length + 34,
            logical_offset: 0,
            logical_length: length,
            padding_length: 0,
        })
        .into_iter()
        .collect();
    from_content(
        length,
        FileContent::from_locations(&locations, length, format!("{:x}", Md5::digest(input))).unwrap(),
    )
}

pub async fn stored(blocks: &dyn FileBlockStore, owner: FileIdentity, input: &[u8]) -> MultipartStreamPart {
    let root = blocks.put(owner, 0, input).await.unwrap();
    let location = Location {
        chunk_id: Some(root.chunk),
        offset: root.offset,
        length: root.physical_length,
        logical_offset: root.logical_offset,
        logical_length: root.logical_length,
        padding_length: root.padding_length,
    };
    let length = input.len() as u64;
    from_content(
        length,
        FileContent::from_locations(&[location], length, format!("{:x}", Md5::digest(input))).unwrap(),
    )
}
