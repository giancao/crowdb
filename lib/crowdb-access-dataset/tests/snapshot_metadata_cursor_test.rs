// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/publication.rs"]
mod publication;
#[path = "common/upload.rs"]
#[allow(dead_code)]
mod upload;

use async_trait::async_trait;
use crowdb_access_dataset::*;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};

const CHECKPOINTS: [&[u8]; 4] = [b"DS\0GUP\0", b"DS\0GMC\0", b"DS\0GSD\0", b"DS\0CGF\0"];

struct TestFenceFailure {
    inner: Arc<upload::TestStore>,
    target: Vec<u8>,
    fail: AtomicBool,
}
#[async_trait]
impl DatasetStore for TestFenceFailure {
    async fn get(&self, key: &[u8]) -> Result<Option<StoredValue>, StoreError> {
        self.inner.get(key).await
    }
    async fn get_bounded(
        &self,
        key: &[u8],
        budget: MetadataScanBudget,
        cancel: &ReadCancellation,
    ) -> Result<Option<StoredValue>, StoreError> {
        self.inner.get_bounded(key, budget, cancel).await
    }
    async fn scan_page(
        &self,
        request: &MetadataScan,
        cancel: &ReadCancellation,
    ) -> Result<MetadataPage, StoreError> {
        self.inner.scan_page(request, cancel).await
    }
    async fn compare_exchange(
        &self,
        key: &[u8],
        expected: Option<&[u8]>,
        value: &[u8],
    ) -> Result<CasOutcome, StoreError> {
        if key == self.target && self.fail.swap(false, Ordering::AcqRel) {
            return Err(StoreError::Failure("injected fence write failure".into()));
        }
        self.inner.compare_exchange(key, expected, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
}

fn scoped(prefix: &[u8], identity: &DatasetIdentity, snapshot: SnapshotId) -> Vec<u8> {
    let mut key = prefix.to_vec();
    key.extend(identity.key().unwrap());
    key.extend(snapshot.as_bytes());
    key
}

#[tokio::test]
async fn failed_index_fence_retries_the_same_row_without_a_checkpoint_write() {
    let store = Arc::new(upload::TestStore::default());
    let clock = Arc::new(AtomicU64::new(1000));
    let authority = DatasetAuthority::new(store.clone()).with_reclaim_clock_for_tests(clock.clone());
    let identity = DatasetIdentity::new(NamespacePath::root(), "failed-fence").unwrap();
    authority.create_dataset(identity.clone()).await.unwrap();
    let snapshot = authority
        .prepare_snapshot_candidate(
            &identity,
            None,
            publication::publication_manifest(1),
            OperationId::random(),
        )
        .await
        .unwrap();
    authority
        .mark_snapshot_reclaim(&identity, snapshot)
        .await
        .unwrap();
    let mut target = scoped(b"DS\0I\0", &identity, snapshot);
    target.push(b'M');
    target.extend(b"sample-1");
    target.extend([0, 0]);
    assert!(store.get(&target).await.unwrap().is_some());
    let fault = Arc::new(TestFenceFailure {
        inner: store.clone(),
        target: target.clone(),
        fail: AtomicBool::new(true),
    });
    let authority = DatasetAuthority::new(fault.clone()).with_reclaim_clock_for_tests(clock.clone());
    let uploads = DatasetUploads::new(fault, Arc::new(upload::TestPayload::default()));
    clock.store(2200, Ordering::Release);
    for prefix in CHECKPOINTS {
        store
            .compare_exchange(
                &scoped(prefix, &identity, snapshot),
                None,
                b"obsolete corrupt progress",
            )
            .await
            .unwrap();
    }
    let mut cursor = SnapshotReclaimCursor::new(identity.clone(), snapshot);
    assert!(authority
        .advance_snapshot_reclaim(&uploads, &mut cursor, &ReadCancellation::new())
        .await
        .is_err());
    assert_ne!(
        store.get(&target).await.unwrap().unwrap().bytes,
        b"snapshot-metadata-retired-v1"
    );
    for _ in 0..32 {
        if authority
            .advance_snapshot_reclaim(&uploads, &mut cursor, &ReadCancellation::new())
            .await
            .unwrap()
            .complete
        {
            assert_eq!(
                store.get(&target).await.unwrap().unwrap().bytes,
                b"snapshot-metadata-retired-v1"
            );
            for prefix in CHECKPOINTS {
                assert_eq!(
                    store
                        .get(&scoped(prefix, &identity, snapshot))
                        .await
                        .unwrap()
                        .unwrap()
                        .bytes,
                    b"obsolete corrupt progress"
                );
            }
            return;
        }
    }
    panic!("index fence failure did not recover");
}

#[tokio::test]
async fn retirement_worker_discovers_only_current_admission_markers() {
    let store = Arc::new(upload::TestStore::default());
    let authority = DatasetAuthority::new(store.clone());
    let uploads = DatasetUploads::new(store.clone(), Arc::new(upload::TestPayload::default()));
    let identity = DatasetIdentity::new(NamespacePath::root(), "obsolete-progress").unwrap();
    let snapshot = SnapshotId::random();
    for prefix in CHECKPOINTS {
        store
            .compare_exchange(&scoped(prefix, &identity, snapshot), None, b"obsolete")
            .await
            .unwrap();
    }
    let scans = store.scans.load(Ordering::Relaxed);
    let writes = store.mutations.load(Ordering::Relaxed);
    let mut cursor = SnapshotReclaimSweep::default();
    authority
        .reclaim_due_page(&uploads, &mut cursor, &ReadCancellation::new())
        .await
        .unwrap();
    assert!(!cursor.has_more());
    assert_eq!(store.scans.load(Ordering::Relaxed) - scans, 1);
    assert_eq!(store.mutations.load(Ordering::Relaxed), writes);
}

#[tokio::test]
async fn obsolete_read_admission_versions_cannot_authorize_reads_or_reclamation() {
    let store = Arc::new(upload::TestStore::default());
    let authority = DatasetAuthority::new(store.clone());
    let identity = DatasetIdentity::new(NamespacePath::root(), "admission-version").unwrap();
    let snapshot = SnapshotId::random();
    let operation = OperationId::random();
    let formats = [
        bincode::serialize(&(1_u16, snapshot, 1_u64, 900_u64)).unwrap(),
        bincode::serialize(&(2_u16, false, 0_u64, 900_u64, vec![(operation, 900_u64)])).unwrap(),
        bincode::serialize(&(
            3_u16,
            true,
            0_u64,
            900_u64,
            vec![(operation, 900_u64)],
            Some(operation),
            true,
        ))
        .unwrap(),
    ];
    let key = scoped(b"DS\0L\0", &identity, snapshot);
    for bytes in formats {
        store.compare_exchange(&key, None, &bytes).await.unwrap();
        assert!(matches!(
            authority.check_snapshot_readable(&identity, snapshot).await,
            Err(AuthorityError::Corrupt)
        ));
        assert!(matches!(
            authority.snapshot_reclaim_after(&identity, snapshot).await,
            Err(AuthorityError::Corrupt)
        ));
        assert_eq!(store.get(&key).await.unwrap().unwrap().bytes, bytes);
        store.delete(&key).await.unwrap();
    }
}
