// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_access_s3::storage::{S3LargeWriteSettings, S3WriteSettings};
use crowdb_chunk_client::SmallWritePolicy;
use crowdb_protocol::chunkdb::rpc::ChunkType;

#[test]
fn s3_policies_own_both_chunk_types_and_independent_limits() {
    let policies = S3WriteSettings {
        small: SmallWritePolicy::new(crowdb_protocol::chunkdb::rpc::ChunkType::S3Shared),
        threshold_ratio: 0.9,
        disk_block_bytes: 1024 * 1024,
        ec_data: 4,
        ec_code: 2,
        large: S3LargeWriteSettings {
            max_chunk_size: Some(64 * 1024 * 1024),
            prefetch_strips_per_chunk: Some(3),
            memory_budget_bytes: Some(32 * 1024 * 1024),
            ..S3LargeWriteSettings::default()
        },
    }
    .policies()
    .unwrap();

    assert_eq!(policies.small.chunk_type, ChunkType::S3Shared);
    assert_eq!(policies.small.conversion_data_num, 4);
    assert_eq!(
        policies.large.object_write_threshold(policies.threshold_ratio),
        3_774_874
    );
    assert_eq!(policies.large.ec_scheme.data_num, 4);
    assert_eq!(policies.large.client.chunk_type, ChunkType::S3Dedicated);
    assert_eq!(policies.large.client.max_chunk_size, 64 * 1024 * 1024);
    assert_eq!(policies.large.client.prefetch_strips_per_chunk, 3);
}

#[test]
fn s3_policy_rejects_invalid_large_capacity() {
    let result = S3WriteSettings {
        small: SmallWritePolicy::new(crowdb_protocol::chunkdb::rpc::ChunkType::S3Shared),
        threshold_ratio: 0.9,
        disk_block_bytes: 1024 * 1024,
        ec_data: 8,
        ec_code: 4,
        large: S3LargeWriteSettings {
            max_chunk_size: Some(0),
            ..S3LargeWriteSettings::default()
        },
    }
    .policies();
    assert!(result.is_err());
}

#[test]
fn routing_uses_the_dedicated_layout_including_mirror_overrides() {
    use crowdb_chunk_client::config::shared_object_length;
    for (data, code, mirror, conversion, expected) in [
        (8, 4, None, true, 7_549_748),
        (4, 2, None, true, 3_774_874),
        (4, 3, None, false, 3_774_874),
        (8, 4, Some(2), true, 943_719),
    ] {
        let policies = S3WriteSettings {
            small: SmallWritePolicy {
                conversion_enabled: conversion,
                ..SmallWritePolicy::new(ChunkType::S3Shared)
            },
            threshold_ratio: 0.9,
            disk_block_bytes: 1024 * 1024,
            ec_data: data,
            ec_code: code,
            large: S3LargeWriteSettings {
                mirror_copies: mirror,
                ..Default::default()
            },
        }
        .policies()
        .unwrap();
        let boundary = policies.large.object_write_threshold(policies.threshold_ratio);
        assert_eq!(boundary, expected);
        assert_eq!(
            shared_object_length(Some(boundary as u64 - 1), boundary),
            Some(boundary - 1)
        );
        assert_eq!(shared_object_length(Some(boundary as u64), boundary), None);
        assert_eq!(shared_object_length(Some(boundary as u64 + 1), boundary), None);
        assert_eq!(
            shared_object_length(Some(5 * 1024 * 1024), boundary).is_some(),
            data == 8 && mirror.is_none()
        );
        assert_eq!(shared_object_length(None, boundary), None);
    }
}
