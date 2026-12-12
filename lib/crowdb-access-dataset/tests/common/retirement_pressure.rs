// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::{fixture::TestCleanup, publication};
use crowdb_access_dataset::*;
use std::sync::{atomic::Ordering, Arc};

pub fn block(test: &TestCleanup, prefix: &[u8], operations: &[OperationId]) {
    test.store.blocked.store(Arc::new(
        operations
            .iter()
            .map(|operation| key(prefix, &test.identity, *operation))
            .collect(),
    ));
}
pub fn observe(test: &TestCleanup, key: Vec<u8>) {
    test.store.observed.store(Some(Arc::new(key)));
    test.store.frozen.store(true, Ordering::Relaxed);
}
pub async fn snapshots(test: &TestCleanup, authority: &DatasetAuthority) -> Vec<SnapshotId> {
    let mut snapshots = Vec::new();
    for marker in 1..=33 {
        let mut manifest: ManifestRecord =
            bincode::deserialize(&publication::publication_manifest(marker)).unwrap();
        if marker == 33 {
            let sample = manifest.samples[0].clone();
            manifest.samples = (0..51)
                .map(|index| SampleRecord {
                    sample_id: vec![index],
                    fields: sample.fields.clone(),
                })
                .collect();
        }
        let snapshot = authority
            .prepare_snapshot_candidate(
                &test.identity,
                None,
                bincode::serialize(&manifest).unwrap(),
                OperationId::from_bytes(&[marker; 16]).unwrap(),
            )
            .await
            .unwrap();
        authority
            .mark_snapshot_reclaim(&test.identity, snapshot)
            .await
            .unwrap();
        snapshots.push(snapshot);
    }
    snapshots
}

pub fn key(prefix: &[u8], identity: &DatasetIdentity, operation: OperationId) -> Vec<u8> {
    let mut key = prefix.to_vec();
    key.extend(identity.key().unwrap());
    key.extend(operation.as_bytes());
    key
}
